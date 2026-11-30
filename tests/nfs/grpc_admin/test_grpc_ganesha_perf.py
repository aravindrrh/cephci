"""
gRPC API performance tests for NFS-Ganesha on cephadm NFS.

Measures latency of gRPC admin/export RPCs under light client load.
"""

import statistics
import time
from shlex import quote

from cli.ceph.ceph import Ceph
from cli.exceptions import ConfigError, OperationFailedError
from cli.utilities.filesys import Unmount

from tests.nfs.grpc_admin.grpc_client import (
    DEFAULT_GRPC_PORT,
    ensure_subvolume_group,
    first_export_id,
    get_client_ids,
    get_grace_period,
    grpc_invoke_kwargs,
    install_grpcurl,
    list_grpc_services,
    open_grpc_firewall,
    prepare_cluster_nodes,
    remove_export,
    resolve_grpc_target,
    setup_grpc_transport,
    show_clients,
    show_exports,
)
from tests.nfs.nfs_operations import cleanup_cluster, setup_nfs_cluster
from utility.log import Log

log = Log(__name__)


def _timed_call(fn, *args, **kwargs):
    start = time.perf_counter()
    result = fn(*args, **kwargs)
    elapsed_ms = (time.perf_counter() - start) * 1000
    return elapsed_ms, result


def _percentile(samples, pct):
    if not samples:
        return 0.0
    ordered = sorted(samples)
    idx = int(len(ordered) * pct / 100)
    idx = min(idx, len(ordered) - 1)
    return ordered[idx]


def _mount_extra_clients(
    clients, nfs_server, nfs_mount, nfs_export, nfs_version, nfs_port
):
    """Mount NFS on additional clients; return list of mounted client nodes.

    Callers must unmount via ``_unmount_extra_clients`` (shared-suite finally)
    so NFSv4 sessions do not leak into later cases.
    """
    # setup_nfs_cluster creates exports as ``{export}_0`` (e.g. /export_0).
    export_path = nfs_export if nfs_export.endswith("_0") else f"{nfs_export}_0"
    mounted = []
    for client in clients[1:]:
        # Clear any stale/leftover mount from earlier suite modules (same
        # hygiene as nfs_operations cleanup): lazy-umount and remove the dir
        # before re-creating it, so mkdir/mount never hits ESTALE remains.
        client.exec_command(
            sudo=True, cmd=f"umount -l {quote(nfs_mount)}", check_ec=False
        )
        client.exec_command(sudo=True, cmd=f"rm -rf {quote(nfs_mount)}", check_ec=False)
        client.exec_command(sudo=True, cmd=f"mkdir -p {quote(nfs_mount)}")
        mount_cmd = (
            f"mount -t nfs -o vers={nfs_version},proto=tcp,port={nfs_port} "
            f"{nfs_server}:{export_path} {quote(nfs_mount)}"
        )
        client.exec_command(sudo=True, cmd=mount_cmd)
        mounted.append(client)
        client.exec_command(
            sudo=True,
            cmd=f"touch {quote(nfs_mount)}/perf_client_{client.hostname}",
        )
    return mounted


def _unmount_extra_clients(mounted_clients, nfs_mount):
    """Best-effort unmount of mounts created by ``_mount_extra_clients``."""
    for client in mounted_clients or []:
        try:
            Unmount(client).unmount(nfs_mount)
            log.info("Unmounted perf mount %s on %s", nfs_mount, client.hostname)
        except Exception as exc:
            log.warning(
                "Unmount perf mount %s on %s failed: %s",
                nfs_mount,
                client.hostname,
                exc,
            )


def run(ceph_cluster, **kw):
    """
    Performance operations (``operation`` config key):

        admin_perf_under_load — list_services / GetGracePeriod latency
        stats_collection_vs_io — poll GetClientIds while light I/O runs
        show_clients_at_scale — ClientMgr.ShowClients latency with mounts
        export_ops_perf — ShowExports / RemoveExport loop latency
    """
    config = kw.get("config", {})
    operation = config.get("operation")
    if not operation:
        raise ConfigError("'operation' is required in config")

    nfs_name = config.get("nfs_name", "cephfs-nfs")
    nfs_export = config.get("nfs_export", "/export")
    nfs_mount = config.get("nfs_mount", "/mnt/nfs")
    nfs_version = config.get("nfs_version", 4.1)
    nfs_port = int(config.get("port", 2049))
    fs_name = config.get("fs_name", "cephfs")
    fs = config.get("fs", "cephfs")
    grpc_port = int(config.get("grpc_port", DEFAULT_GRPC_PORT))
    samples = int(config.get("samples", 20))
    p99_max_ms = float(config.get("p99_max_ms", 5000))

    setup_cluster = config.get("setup_nfs_cluster", True)
    cleanup_nfs = config.get("cleanup_nfs_cluster", setup_cluster)

    clients, nfs_nodes, client, nfs_node, nfs_server, nfs_ip = prepare_cluster_nodes(
        ceph_cluster, config
    )
    target = resolve_grpc_target(config, nfs_ip)
    installers = ceph_cluster.get_nodes("installer")
    installer = installers[0] if installers else None
    # Temp ceph exports created by export_ops_perf (cleaned when shared suite keeps NFS).
    temp_export_paths = []
    # Extra client mounts from stats/show_clients ops (must unmount in finally).
    extra_mounted = []

    try:
        install_grpcurl(client)
        open_grpc_firewall(nfs_node, grpc_port)
        ensure_subvolume_group(client, fs_name, ceph_cluster=ceph_cluster)
        if setup_cluster:
            setup_nfs_cluster(
                clients=clients[:1],
                nfs_server=nfs_server,
                port=nfs_port,
                version=nfs_version,
                nfs_name=nfs_name,
                nfs_mount=nfs_mount,
                fs_name=fs_name,
                export=nfs_export,
                fs=fs,
                ceph_cluster=ceph_cluster,
            )
        transport = setup_grpc_transport(config, [client], installer, nfs_name)
        kw_tls = grpc_invoke_kwargs(transport)

        if operation == "admin_perf_under_load":
            latencies = []
            for _ in range(samples):
                ms, (ok, _) = _timed_call(list_grpc_services, client, target, **kw_tls)
                if ok:
                    latencies.append(ms)
                ms, (ok, _, _) = _timed_call(get_grace_period, client, target, **kw_tls)
                if ok:
                    latencies.append(ms)
            if len(latencies) < samples:
                raise OperationFailedError("Insufficient successful RPC samples")
            p50 = statistics.median(latencies)
            p99 = _percentile(latencies, 99)
            log.info(
                "Admin perf: p50=%.1fms p99=%.1fms (n=%s)", p50, p99, len(latencies)
            )
            if p99 > p99_max_ms:
                raise OperationFailedError(
                    f"p99 latency {p99:.1f}ms exceeds threshold {p99_max_ms}ms"
                )

        elif operation == "stats_collection_vs_io":
            extra_mounted = _mount_extra_clients(
                clients, nfs_server, nfs_mount, nfs_export, nfs_version, nfs_port
            )
            latencies = []
            for i in range(samples):
                client.exec_command(
                    sudo=True,
                    cmd=f"dd if=/dev/zero of={nfs_mount}/perf_io_{i} bs=4k count=16 "
                    "oflag=dsync 2>/dev/null",
                    check_ec=False,
                )
                ms, (ok, _, _) = _timed_call(get_client_ids, client, target, **kw_tls)
                if ok:
                    latencies.append(ms)
            if not latencies:
                raise OperationFailedError("No successful GetClientIds during I/O")
            p99 = _percentile(latencies, 99)
            log.info("Stats vs I/O: p99 GetClientIds=%.1fms", p99)
            if p99 > p99_max_ms:
                raise OperationFailedError(
                    f"GetClientIds p99 {p99:.1f}ms too high during I/O"
                )

        elif operation == "show_clients_at_scale":
            num_clients = min(len(clients), int(config.get("clients", 3)))
            extra_mounted = _mount_extra_clients(
                clients[:num_clients],
                nfs_server,
                nfs_mount,
                nfs_export,
                nfs_version,
                nfs_port,
            )
            latencies = []
            for _ in range(samples):
                ms, (ok, mgr_clients, _) = _timed_call(
                    show_clients, client, target, **kw_tls
                )
                if ok:
                    latencies.append(ms)
                    log.info(
                        "ShowClients returned %s clients in %.1fms",
                        len(mgr_clients),
                        ms,
                    )
            if not latencies:
                raise OperationFailedError("ClientMgr.ShowClients failed at scale")
            p99 = _percentile(latencies, 99)
            if p99 > p99_max_ms:
                raise OperationFailedError(
                    f"ShowClients-scale p99 {p99:.1f}ms exceeds {p99_max_ms}ms"
                )

        elif operation == "export_ops_perf":
            # Measure ShowExports + RemoveExport using temporary ceph-created exports.
            latencies = []
            remove_samples = 0
            loops = int(config.get("export_loops", min(samples, 5)))
            for i in range(loops):
                exp_path = f"{nfs_export}_grpc_perf_{i}"
                Ceph(client).nfs.export.create(
                    fs_name=fs_name,
                    nfs_name=nfs_name,
                    nfs_export=exp_path,
                    fs=fs,
                )
                # Track before any failure so shared-suite finally can delete leftovers.
                temp_export_paths.append(exp_path)
                time.sleep(2)
                ms_show, (ok, exports, _) = _timed_call(
                    show_exports, client, target, **kw_tls
                )
                if not ok:
                    raise OperationFailedError(
                        "ShowExports failed during export_ops_perf"
                    )
                latencies.append(ms_show)
                # Match the temporary export — never remove an unmatched primary export.
                export_id = None
                for entry in exports:
                    pseudo = entry.get("pseudoPath") or entry.get("pseudo_path") or ""
                    if exp_path in pseudo:
                        export_id = first_export_id([entry])
                        break
                if export_id is None:
                    raise OperationFailedError(
                        f"Could not match export {exp_path} in ShowExports; "
                        "RemoveExport was not exercised"
                    )
                ms_rm, (ok, raw_rm) = _timed_call(
                    remove_export, client, target, export_id, **kw_tls
                )
                if ok:
                    latencies.append(ms_rm)
                    remove_samples += 1
                    # gRPC remove succeeded; still delete ceph export object.
                    try:
                        Ceph(client).nfs.export.delete(nfs_name, exp_path)
                        if exp_path in temp_export_paths:
                            temp_export_paths.remove(exp_path)
                    except Exception as exc:
                        log.warning(
                            "ceph nfs export delete %s after RemoveExport: %s",
                            exp_path,
                            exc,
                        )
                else:
                    raise OperationFailedError(
                        f"RemoveExport({export_id}) for {exp_path} failed: {raw_rm}"
                    )
            if not latencies:
                raise OperationFailedError("No export op latency samples collected")
            if remove_samples < 1:
                raise OperationFailedError(
                    "export_ops_perf collected ShowExports samples but no "
                    "successful RemoveExport timings"
                )
            p99 = _percentile(latencies, 99)
            log.info(
                "Export ops perf p99=%.1fms (n=%s remove_n=%s)",
                p99,
                len(latencies),
                remove_samples,
            )
            if p99 > p99_max_ms:
                raise OperationFailedError(
                    f"Export ops p99 {p99:.1f}ms exceeds {p99_max_ms}ms"
                )

        else:
            raise ConfigError(f"Unknown perf operation: {operation}")

        log.info("TEST PASSED - gRPC perf operation=%s target=%s", operation, target)
        return 0

    except (ConfigError, OperationFailedError) as exc:
        log.error("Perf test failed: %s", exc)
        return 1
    except Exception as exc:
        log.error("Perf test failed: %s", exc)
        import traceback

        log.error(traceback.format_exc())
        return 1
    finally:
        try:
            _unmount_extra_clients(extra_mounted, nfs_mount)
            # Shared suite keeps the NFS cluster — delete only temp exports we created.
            if (not cleanup_nfs) and temp_export_paths:
                for path in list(temp_export_paths):
                    try:
                        Ceph(client).nfs.export.delete(nfs_name, path)
                        log.info("Deleted leftover perf export %s", path)
                    except Exception as exc:
                        log.warning(
                            "ceph nfs export delete %s during perf cleanup: %s",
                            path,
                            exc,
                        )
            if cleanup_nfs:
                cleanup_cluster(
                    client, nfs_mount, nfs_name, nfs_export, nfs_nodes=nfs_node
                )
        except Exception as exc:
            log.warning("Cleanup error (non-fatal): %s", exc)
