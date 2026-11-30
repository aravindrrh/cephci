"""
NFS-Ganesha gRPC API tests (management / stats plane).

Uses the ``operation`` config key to select a scenario. All operations invoke
gRPC interfaces only — D-Bus parity and NFS protocol regression are out of scope.
"""

import json
import re
from shlex import quote
from time import sleep

from cli.ceph.ceph import Ceph
from cli.exceptions import ConfigError, OperationFailedError
from cli.utilities.filesys import Mount, Unmount
from tests.nfs.grpc_admin.grpc_client import (
    CACHE_MGR_SHOW_RPCS,
    DEFAULT_GRPC_PORT,
    _norm_export_path,
    _write_counters_positive,
    add_client,
    add_export,
    admin_rpc,
    cache_mgr_rpc,
    check_blocked_operation,
    client_stats,
    disconnect_nfsv41_client,
    display_export,
    ensure_subvolume_group,
    export_stats,
    fake_recall,
    first_export_id,
    get_client_ids,
    get_grace_period,
    get_session_ids,
    grpc_invoke_kwargs,
    install_grpcurl,
    list_grpc_services,
    open_grpc_firewall,
    prepare_cluster_nodes,
    qos_mgr_rpc,
    remove_client,
    remove_export,
    resolve_grpc_target,
    set_cluster_members,
    setup_grpc_transport,
    show_clients,
    show_cluster_members,
    show_exports,
    start_grace_with_event,
    update_export,
    verify_expected_services,
    verify_grpc_port_listening,
)
from tests.nfs.grpc_admin.grpc_deploy import (
    deploy_grpc_certs_if_configured,
    find_nfs_instance_dirs,
)
from tests.nfs.nfs_operations import cleanup_cluster, nfs_log_parser, setup_nfs_cluster
from utility.log import Log

log = Log(__name__)

GRACE_EVENT_OPS = {
    "start_grace_event_0": 0,
    "start_grace_event_2": 2,
    "start_grace_event_4": 4,
    "start_grace_event_5": 5,
    "grace_event_0": 0,
    "grace_event_2": 2,
    "grace_event_4": 4,
    "grace_event_5": 5,
}


def _is_transient_grpc_error(raw):
    """True for short-lived gRPC transport drops (ReReadConfig EOF, etc.)."""
    text = (raw or "").lower()
    return any(
        marker in text
        for marker in (
            "unavailable",
            "error reading from server: eof",
            "connection reset",
            "transport is closing",
        )
    )


def _probe_export_writable(client, mount_point, attempts=5, sleep_s=2):
    """
    Return True when *mount_point* accepts a write.

    Retries cover client-side cache / remount lag after Access_Type RO→RW
    (UpdateExport). Exhaustion must still fail the caller — this is not a
    substitute for proving the server restored RW.
    """
    probe = f"{mount_point}/grpc_rw_probe"
    for attempt in range(1, attempts + 1):
        out, _ = client.exec_command(
            sudo=True,
            cmd=f"touch {quote(probe)} 2>/dev/null; echo __EC:$?",
            check_ec=False,
        )
        if "__EC:0" in (out or ""):
            client.exec_command(
                sudo=True, cmd=f"rm -f {quote(probe)}", check_ec=False
            )
            return True
        log.info(
            "Writable probe failed on %s attempt %s/%s: %s",
            mount_point,
            attempt,
            attempts,
            (out or "").strip(),
        )
        sleep(sleep_s)
    return False


def _setup_additional_mounts(clients, nfs_server, nfs_export, nfs_mount, version, port):
    """Mount export on clients[1:] and return (client, mount_point) pairs.

    Append to *mount_points* before the writable probe so ``finally`` still
    unmounts if the probe fails (avoids leaked NFSv4 sessions that make
    RemoveClient return ``in use (busy)``).
    """
    mount_points = []
    for i, client in enumerate(clients[1:], start=1):
        mount_point = f"{nfs_mount}_{i}"
        client.create_dirs(dir_path=mount_point, sudo=True)
        try:
            # Mount.nfs returns None on success; raises MountFailedError on failure.
            Mount(client).nfs(
                mount=mount_point,
                version=version,
                port=port,
                server=nfs_server,
                export=nfs_export,
            )
        except Exception as exc:
            log.error("Failed to mount NFS on %s: %s", client.hostname, exc)
            continue
        mount_points.append((client, mount_point))
        if not _probe_export_writable(client, mount_point):
            _cleanup_additional_mounts([(client, mount_point)])
            mount_points.pop()
            raise OperationFailedError(
                f"Mount {mount_point} on {client.hostname} succeeded but export "
                "is not writable (Permission denied / post-RO race). Ensure "
                "UpdateExport restored Access_Type=RW before ClientMgr cases."
            )
        sleep(2)
    return mount_points


def _cleanup_additional_mounts(mount_points):
    for client, mount_point in mount_points:
        try:
            client.exec_command(
                sudo=True,
                cmd=f"rm -rf -- {quote(mount_point)}/*",
                check_ec=False,
                timeout=300,
            )
            Unmount(client).unmount(mount_point)
            client.exec_command(
                sudo=True,
                cmd=f"rm -rf -- {quote(mount_point)}",
                check_ec=False,
                timeout=300,
            )
        except Exception as exc:
            log.warning("Cleanup error on %s: %s", client.hostname, exc)


def _mount_is_active(client, mount_point):
    """True when *mount_point* appears in the client's mount table."""
    out, _ = client.exec_command(
        sudo=True,
        cmd=f"findmnt -n {quote(mount_point)} 2>/dev/null || true",
        check_ec=False,
    )
    return bool((out or "").strip())


def _unmount_nfs_mounts_on_client(client, nfs_mount):
    """Best-effort unmount primary and numbered additional NFS mounts on *client*."""
    candidates = [nfs_mount] + [f"{nfs_mount}_{i}" for i in range(1, 8)]
    for mount_point in candidates:
        if not _mount_is_active(client, mount_point):
            continue
        try:
            Unmount(client).unmount(mount_point)
            log.info("Unmounted %s on %s", mount_point, client.hostname)
        except Exception as exc:
            log.warning(
                "Unmount %s on %s failed: %s", mount_point, client.hostname, exc
            )


def _ips_match(left, right):
    """Compare client IPs loosely (ignore IPv4-mapped IPv6 prefix)."""

    def _norm(value):
        text = str(value or "").strip().lower()
        if text.startswith("::ffff:"):
            text = text[7:]
        return text

    a, b = _norm(left), _norm(right)
    return bool(a) and a == b


def _remount_nfs_export(
    client, nfs_server, export_path, nfs_mount, nfs_version, nfs_port
):
    """Unmount/remount *nfs_mount*; return True on success."""
    try:
        Unmount(client).unmount(nfs_mount)
    except Exception as exc:
        log.warning("Unmount %s before remount: %s", nfs_mount, exc)
    try:
        client.create_dirs(dir_path=nfs_mount, sudo=True)
        # Mount.nfs returns None on success; raises MountFailedError on failure.
        Mount(client).nfs(
            mount=nfs_mount,
            version=nfs_version,
            port=nfs_port,
            server=nfs_server,
            export=export_path,
        )
        return True
    except Exception as exc:
        log.warning(
            "Remount %s (export=%s server=%s) failed: %s",
            nfs_mount,
            export_path,
            nfs_server,
            exc,
        )
        return False


def _delete_ceph_nfs_export(client, nfs_name, export_path):
    """Best-effort ``ceph nfs export delete`` for leftover suite exports."""
    path = str(export_path or "").strip()
    if not path:
        return
    try:
        Ceph(client).nfs.export.delete(nfs_name, path)
        log.info("Deleted ceph nfs export %s on %s", path, nfs_name)
    except Exception as exc:
        log.warning("ceph nfs export delete %s failed: %s", path, exc)


def _write_export_config(nfs_node, path, content):
    """Write an EXPORT config snippet on the NFS node for Add/UpdateExport."""
    # Escape single quotes for shell-safe write via printf.
    escaped = content.replace("'", "'\"'\"'")
    nfs_node.exec_command(
        sudo=True,
        cmd=f"printf '%s' '{escaped}' > {path}",
    )


def _stage_export_config(nfs_node, nfs_name, filename, content):
    """
    Write EXPORT config into the cephadm NFS instance ``etc/ganesha`` dir.

    That directory is bind-mounted into the container, so ganesha can read
    ``/etc/ganesha/<filename>`` when AddExport/UpdateExport is called.

    Returns:
        str: Path as seen inside the ganesha container.
    """
    _, instance_dirs = find_nfs_instance_dirs(nfs_node, nfs_name)
    host_path = f"{instance_dirs[0]}/etc/ganesha/{filename}"
    _write_export_config(nfs_node, host_path, content)
    container_path = f"/etc/ganesha/{filename}"
    log.info(
        "Staged export config on host %s (container path %s)",
        host_path,
        container_path,
    )
    return container_path


def _build_ceph_export_block(
    export_id,
    pseudo,
    fs_name,
    user_id,
    secret,
    access_type="RW",
    path="/",
):
    """Return a Ganesha EXPORT {...} block for CEPH FSAL."""
    return (
        f"EXPORT {{\n"
        f"  Export_Id = {export_id};\n"
        f'  Path = "{path}";\n'
        f'  Pseudo = "{pseudo}";\n'
        f"  Access_Type = {access_type};\n"
        f"  Protocols = 4;\n"
        f"  Transports = TCP;\n"
        f"  FSAL {{\n"
        f"    Name = CEPH;\n"
        f'    User_Id = "{user_id}";\n'
        f'    Secret_Access_Key = "{secret}";\n'
        f'    Filesystem = "{fs_name}";\n'
        f"  }}\n"
        f"}}\n"
    )


def _parse_cephx_key(auth_raw):
    """Extract the key= value from ``ceph auth get`` output."""
    for line in (auth_raw or "").splitlines():
        text = line.strip()
        if text.startswith("key"):
            parts = text.split("=", 1)
            if len(parts) == 2 and parts[1].strip():
                return parts[1].strip()
    return None


def _resolve_fsal_creds(client, nfs_name, export_path, config):
    """
    Resolve CEPH FSAL User_Id / Secret_Access_Key / Path for Add/UpdateExport.

    Prefers suite overrides; otherwise reads ``user_id`` / ``path`` from
    ``ceph nfs export info`` and the CephX key via ``ceph auth get``.
    An empty secret causes Ganesha block validation / Permission denied.
    Path must match a location the CephX caps allow (not always ``/``).

    Returns:
        tuple: (user_id, secret, cephfs_path)
    """
    user_override = config.get("fsal_user_id")
    secret_override = config.get("fsal_secret_access_key")
    path_override = config.get("fsal_cephfs_path")

    info = Ceph(client).nfs.export.info(nfs_name, export_path)
    if isinstance(info, str):
        try:
            info = json.loads(info)
        except json.JSONDecodeError as exc:
            raise OperationFailedError(
                f"ceph nfs export info {nfs_name} {export_path} "
                f"not JSON: {info!r}"
            ) from exc
    if not isinstance(info, dict):
        raise OperationFailedError(
            f"ceph nfs export info {nfs_name} {export_path} "
            f"unexpected: {info!r}"
        )
    fsal = info.get("fsal") or {}
    user_id = user_override or fsal.get("user_id")
    if not user_id:
        raise OperationFailedError(
            f"No FSAL user_id for {nfs_name} {export_path}; "
            "set fsal_user_id or ensure the export exists"
        )
    ceph_path = path_override or info.get("path") or "/"
    if not str(ceph_path).startswith("/"):
        ceph_path = f"/{ceph_path}"

    if secret_override is not None and str(secret_override).strip():
        return str(user_id), str(secret_override).strip(), str(ceph_path)

    entity = (
        str(user_id)
        if str(user_id).startswith("client.")
        else f"client.{user_id}"
    )
    auth_raw = Ceph(client).auth.get(entity)
    secret = _parse_cephx_key(auth_raw)
    if not secret:
        raise OperationFailedError(
            f"Could not parse CephX key for {entity} from auth get output"
        )
    log.info(
        "Resolved FSAL creds from live export %s user_id=%s path=%s key_len=%s",
        export_path,
        user_id,
        ceph_path,
        len(secret),
    )
    return str(user_id), secret, str(ceph_path)


def _export_expression_for_id(export_id, override=None):
    """
    Build AddExport/UpdateExport ``export_expression``.

    Bare ``EXPORT`` fails with ``Failed to find export nodes: Invalid argument``;
    Ganesha expects a libconfig selector such as ``EXPORT(Export_Id=14)``.
    """
    if override:
        return override
    if export_id is None:
        raise OperationFailedError(
            "export_expression requires Export_Id "
            "(use EXPORT(Export_Id=<id>) or set export_id)"
        )
    return f"EXPORT(Export_Id={int(export_id)})"


# nfsAdmin RPCs exercised by dedicated operations (Shutdown intentionally omitted).
ADMIN_EMPTY_OPS = {
    "purge_gids": "PurgeGids",
    "purge_netgroups": "PurgeNetGroups",
    "init_fd_limit": "InitFdLimit",
    "purge_idmapper_cache": "PurgeIdmapperCache",
    "purge_idmapper_negative_cache": "PurgeIdmapperNegativeCache",
    "malloc_untrace": "MallocUntrace",
    "trim_call": "TrimCall",
    "reread_config": "ReReadConfig",
    "trim_status": "TrimStatus",
}


def run(ceph_cluster, **kw):
    """
    Run a gRPC API test scenario.

    Supported operations:
        verify_port, list_services,
        get_grace_period, start_grace_event_0|2|4|5,
        get_client_ids, get_session_ids,
        show_clients_empty, show_clients_active, show_clients_and_sessions,
        show_exports, display_export, add_export, remove_export, update_export,
        show_clients_mgr, add_client, remove_client, disconnect_nfsv41_client,
        reread_config, trim_status, trim_enable, trim_disable, trim_call,
        purge_gids, purge_netgroups, init_fd_limit,
        purge_idmapper_cache, purge_idmapper_negative_cache,
        malloc_trace, malloc_untrace,
        show_cluster_members, set_cluster_members, fake_recall,
        cache_mgr_smoke (ShowIdMapperUsers + Show* after NFS I/O),
        qos_get_export_bandwidth,
        export_stats_smoke, client_stats_smoke,
        setup_shared_nfs / cleanup_shared_nfs (suite-wide lifecycle),
        shutdown (destructive — opt-in, not scheduled)

    Suite tip: run ``setup_shared_nfs`` once, set ``setup_nfs_cluster: false``
    and ``cleanup_nfs_cluster: false`` on API cases, then ``cleanup_shared_nfs``.
    """
    config = kw.get("config", {})
    operation = config.get("operation")
    if not operation:
        raise ConfigError("'operation' is required in config")

    skip_rc = check_blocked_operation(operation, config)
    if skip_rc is not None:
        return skip_rc

    if operation == "shutdown" and not config.get("allow_shutdown", False):
        log.info("SKIP: shutdown is destructive — set allow_shutdown: true to enable")
        return -1

    nfs_name = config.get("nfs_name", "cephfs-nfs")
    nfs_export = config.get("nfs_export", "/export")
    nfs_mount = config.get("nfs_mount", "/mnt/nfs")
    nfs_version = config.get("nfs_version", 4.1)
    nfs_port = config.get("port", 2049)
    fs_name = config.get("fs_name", "cephfs")
    fs = config.get("fs", "cephfs")
    subvolume_group = config.get("subvolume_group", "ganeshagroup")
    # Shared-suite mode: setup/cleanup only when explicitly requested.
    setup_cluster = config.get("setup_nfs_cluster", True)
    cleanup_nfs = config.get("cleanup_nfs_cluster", setup_cluster)
    if operation == "setup_shared_nfs":
        setup_cluster = True
        cleanup_nfs = False
    elif operation == "cleanup_shared_nfs":
        setup_cluster = False
        cleanup_nfs = True

    clients, nfs_nodes, client, nfs_node, nfs_server, nfs_ip = prepare_cluster_nodes(
        ceph_cluster, config
    )
    installers = ceph_cluster.get_nodes("installer")
    installer = installers[0] if installers else None
    target = resolve_grpc_target(config, nfs_ip)
    additional_mounts = []
    # Extra exports created by this case (cleaned without destroying the NFS cluster).
    extra_export_ids = []
    extra_export_paths = []
    kw_tls = None
    shared_mode = not cleanup_nfs
    # Set in finally when shared-suite export cleanup leaves lingering exports.
    shared_cleanup_failed = False
    rc = 1

    log.info("Running gRPC API operation: %s", operation)
    log.info("Target: %s", target)
    log.info(
        "NFS lifecycle: setup=%s cleanup=%s",
        setup_cluster,
        cleanup_nfs,
    )

    try:
        for c in clients:
            install_grpcurl(c)
        open_grpc_firewall(nfs_node, int(config.get("grpc_port", DEFAULT_GRPC_PORT)))
        ensure_subvolume_group(
            client, fs_name, subvolume_group, ceph_cluster=ceph_cluster
        )

        if setup_cluster:
            setup_nfs_cluster(
                clients=[client],
                nfs_server=nfs_server,
                port=nfs_port,
                version=nfs_version,
                nfs_name=nfs_name,
                nfs_mount=nfs_mount,
                fs_name=fs_name,
                export=nfs_export,
                fs=fs,
                ceph_cluster=ceph_cluster,
                enable_rdma=config.get("enable_rdma", False),
                rdma_port=config.get("rdma_port"),
            )
            deploy_grpc_certs_if_configured(config, nfs_node, nfs_name, installer)

        export_path = f"{nfs_export}_0"

        if operation != "cleanup_shared_nfs":
            transport = setup_grpc_transport(config, clients, installer, nfs_name)
            kw_tls = grpc_invoke_kwargs(transport)
            log.info(
                "NFS gRPC transport: %s",
                "mTLS" if transport["use_mtls"] else "plaintext",
            )

        if operation == "cleanup_shared_nfs":
            # Run destroy in-body so PASS/FAIL reflects cleanup success.
            cleanup_cluster(client, nfs_mount, nfs_name, nfs_export, nfs_nodes=nfs_node)
            cleanup_nfs = False  # avoid double-destroy in finally
            log.info("TEST PASSED - gRPC API operation=%s", operation)
            rc = 0
        elif operation == "setup_shared_nfs":
            if not verify_grpc_port_listening(nfs_node):
                raise OperationFailedError(
                    "gRPC port not listening after setup_shared_nfs"
                )
            ok, services = list_grpc_services(client, target, **kw_tls)
            if not ok or not services:
                raise OperationFailedError(
                    "gRPC discovery failed after setup_shared_nfs"
                )
            # Prove the shared mount is usable for later I/O-based cases.
            probe = f"{nfs_mount}/grpc_shared_setup_probe"
            out, _ = client.exec_command(
                sudo=True,
                cmd=(
                    f"dd if=/dev/zero of={probe} bs=4k count=1 oflag=dsync "
                    f"2>/dev/null; echo __EC:$?; rm -f {probe}"
                ),
                check_ec=False,
            )
            if "__EC:0" not in (out or ""):
                raise OperationFailedError(
                    f"Shared NFS mount {nfs_mount} not writable after setup: {out}"
                )
            log.info(
                "Shared NFS ready: mount=%s export=%s services=%s",
                nfs_mount,
                export_path,
                len(services),
            )

        elif operation == "verify_port":
            if not verify_grpc_port_listening(nfs_node):
                raise OperationFailedError("gRPC port is not listening")

        elif operation == "list_services":
            ok, services = list_grpc_services(client, target, **kw_tls)
            require_all = bool(config.get("require_all_services", False))
            if not ok or not verify_expected_services(
                services, require_all=require_all
            ):
                raise OperationFailedError("Expected gRPC services not discovered")

        elif operation == "get_grace_period":
            ok, ingrace, raw = get_grace_period(client, target, **kw_tls)
            if not ok or not isinstance(ingrace, bool):
                raise OperationFailedError(f"GetGracePeriod invalid response: {raw}")
            log.info("Grace period state ingrace=%s", ingrace)

        elif operation in GRACE_EVENT_OPS:
            event_id = GRACE_EVENT_OPS[operation]
            ok, response = start_grace_with_event(
                client,
                target,
                event_id,
                node_id=int(config.get("node_id", 1)),
                ip_addr=config.get("grace_ip", nfs_ip),
                **kw_tls,
            )
            if not ok:
                raise OperationFailedError(
                    f"StartGraceWithEvent event {event_id} failed: {response}"
                )
            sleep(int(config.get("post_grace_sleep", 5)))

        elif operation == "show_clients_empty":
            ok, client_ids, _ = get_client_ids(client, target, **kw_tls)
            if not ok:
                raise OperationFailedError("GetClientIds RPC failed")
            log.info("Client IDs with primary mount only: %s", client_ids)

        elif operation in ("show_clients_active", "show_clients_and_sessions"):
            if len(clients) > 1:
                additional_mounts = _setup_additional_mounts(
                    clients,
                    nfs_server,
                    export_path,
                    nfs_mount,
                    nfs_version,
                    nfs_port,
                )
            sleep(int(config.get("client_settle_sleep", 10)))

            ok, client_ids, _ = get_client_ids(client, target, **kw_tls)
            if not ok or not client_ids:
                raise OperationFailedError(
                    "GetClientIds failed or returned empty list with active mounts"
                )
            log.info("Active client IDs: %s", client_ids)

            if operation == "show_clients_and_sessions":
                ok, session_ids, raw = get_session_ids(client, target, **kw_tls)
                # Blank strings are filtered in the helper; empty list is a fail.
                if not ok or not session_ids:
                    raise OperationFailedError(
                        "GetSessionIds failed or returned no non-empty session IDs "
                        f"with active mounts: {raw}"
                    )
                log.info("Active session IDs: %s", session_ids)

        elif operation == "get_client_ids":
            ok, client_ids, _ = get_client_ids(client, target, **kw_tls)
            if not ok:
                raise OperationFailedError("GetClientIds RPC failed")
            log.info("Client IDs: %s", client_ids)

        elif operation == "get_session_ids":
            ok, session_ids, raw = get_session_ids(client, target, **kw_tls)
            if not ok:
                raise OperationFailedError(f"GetSessionIds RPC failed: {raw}")
            if not session_ids and not config.get("allow_empty_session_ids", False):
                raise OperationFailedError(
                    f"GetSessionIds returned no non-empty session IDs: {raw}"
                )
            log.info("Session IDs: %s", session_ids)

        # ---- ExportService -------------------------------------------------
        elif operation == "show_exports":
            ok, exports, raw = show_exports(client, target, **kw_tls)
            if not ok:
                raise OperationFailedError(f"ShowExports failed: {raw}")
            if not exports and not config.get("allow_empty_exports", False):
                raise OperationFailedError("ShowExports returned no exports")
            log.info("ShowExports count=%s: %s", len(exports), exports)

        elif operation == "display_export":
            ok, exports, raw = show_exports(client, target, **kw_tls)
            if not ok:
                raise OperationFailedError(f"ShowExports failed: {raw}")
            export_id = config.get("export_id", first_export_id(exports))
            if export_id is None:
                raise OperationFailedError("No export_id available for DisplayExport")
            ok, payload, raw = display_export(client, target, export_id, **kw_tls)
            if not ok:
                raise OperationFailedError(f"DisplayExport({export_id}) failed: {raw}")
            log.info("DisplayExport payload keys=%s", list(payload.keys()))

        elif operation == "add_export":
            filename = config.get("export_config_filename", "grpc_add_export.conf")
            content = config.get("export_config_content")
            export_id = int(config.get("new_export_id", 77))
            pseudo = config.get("new_export_pseudo", "/grpc_added_export")
            if not content:
                user_id, secret, ceph_path = _resolve_fsal_creds(
                    client, nfs_name, export_path, config
                )
                content = _build_ceph_export_block(
                    export_id=export_id,
                    pseudo=pseudo,
                    fs_name=fs_name,
                    user_id=user_id,
                    secret=secret,
                    access_type=config.get("access_type", "RW"),
                    path=ceph_path,
                )
            # Prefer config override path (already container-visible); else stage
            # into the bind-mounted etc/ganesha directory.
            if config.get("export_config_path"):
                file_path = config["export_config_path"]
                _write_export_config(nfs_node, file_path, content)
            else:
                file_path = _stage_export_config(nfs_node, nfs_name, filename, content)
            # When suite supplies export_config_content, derive id/pseudo from it
            # so ShowExports verification does not use unrelated defaults.
            id_match = re.search(r"Export_Id\s*=\s*(\d+)", content or "")
            if id_match:
                export_id = int(id_match.group(1))
            pseudo_match = re.search(r'Pseudo\s*=\s*"([^"]+)"', content or "")
            if pseudo_match:
                pseudo = pseudo_match.group(1)
            # IBMCEPH-22737: bare "EXPORT" is Invalid argument; select by Export_Id.
            expression = _export_expression_for_id(
                export_id, config.get("export_expression")
            )
            ok, exports_before, _ = show_exports(client, target, **kw_tls)
            if not ok:
                raise OperationFailedError("ShowExports before AddExport failed")
            before_ids = {
                int(i)
                for i in (e.get("exportId", e.get("export_id")) for e in exports_before)
                if i is not None
            }
            ok, raw = add_export(client, target, file_path, expression, **kw_tls)
            if not ok:
                raise OperationFailedError(f"AddExport failed: {raw}")
            # Track immediately — verification/remove can fail and must not leak
            # into later shared-suite cases.
            if config.get("cleanup_added_export", True):
                if export_id is not None:
                    extra_export_ids.append(int(export_id))
                if pseudo:
                    extra_export_paths.append(pseudo)
            sleep(2)
            ok, exports, _ = show_exports(client, target, **kw_tls)
            if not ok:
                raise OperationFailedError("ShowExports after AddExport failed")
            after_ids = {
                int(i)
                for i in (e.get("exportId", e.get("export_id")) for e in exports)
                if i is not None
            }
            # If config id was wrong, adopt the single newly appeared id for cleanup.
            if config.get("cleanup_added_export", True) and export_id not in after_ids:
                new_ids = after_ids - before_ids
                if len(new_ids) == 1:
                    real_id = next(iter(new_ids))
                    if export_id is not None and int(export_id) in extra_export_ids:
                        extra_export_ids.remove(int(export_id))
                    export_id = real_id
                    extra_export_ids.append(int(export_id))
            want_pseudo = _norm_export_path(pseudo)
            pseudos = {
                _norm_export_path(e.get("pseudoPath") or e.get("pseudo_path") or "")
                for e in exports
            }
            added_by_id = export_id in after_ids and export_id not in before_ids
            added_by_pseudo = bool(want_pseudo) and want_pseudo in pseudos
            if not (added_by_id or added_by_pseudo):
                raise OperationFailedError(
                    f"AddExport reported success but export not in ShowExports; "
                    f"expected id={export_id} pseudo={pseudo} before={before_ids} "
                    f"after={after_ids} exports={exports}"
                )
            log.info(
                "AddExport verified id=%s pseudo=%s exports=%s",
                export_id,
                pseudo,
                exports,
            )
            # Best-effort immediate remove; finally still covers leftovers.
            if config.get("cleanup_added_export", True) and export_id is not None:
                ok_rm, raw_rm = remove_export(client, target, export_id, **kw_tls)
                if ok_rm:
                    log.info("Removed AddExport id=%s after verification", export_id)
                    if int(export_id) in extra_export_ids:
                        extra_export_ids.remove(int(export_id))
                    if pseudo in extra_export_paths:
                        extra_export_paths.remove(pseudo)
                else:
                    log.warning(
                        "Immediate RemoveExport(%s) after AddExport failed: %s; "
                        "leaving for shared-suite finally cleanup",
                        export_id,
                        raw_rm,
                    )

        elif operation == "remove_export":
            # Prefer suite-provided export_id; else create a second ceph export and remove it.
            export_id = config.get("export_id")
            created_path = None
            if export_id is None:
                created_path = config.get("remove_export_path", f"{nfs_export}_grpc_rm")
                Ceph(client).nfs.export.create(
                    fs_name=fs_name,
                    nfs_name=nfs_name,
                    nfs_export=created_path,
                    fs=fs,
                )
                # Track immediately so shared-suite leftovers are cleaned on failure.
                extra_export_paths.append(created_path)
                sleep(int(config.get("export_settle_sleep", 5)))
                ok, exports, raw = show_exports(client, target, **kw_tls)
                if not ok:
                    raise OperationFailedError(f"ShowExports failed: {raw}")
                # Match the export we just created — never fall back to an
                # arbitrary id (could remove the primary setup export).
                for entry in exports:
                    pseudo = entry.get("pseudoPath") or entry.get("pseudo_path") or ""
                    full = entry.get("fullPath") or entry.get("full_path") or ""
                    if created_path in pseudo or created_path in full:
                        export_id = first_export_id([entry])
                        break
            if export_id is None:
                raise OperationFailedError(
                    f"Could not resolve export_id for RemoveExport "
                    f"(created_path={created_path})"
                )
            ok, raw = remove_export(client, target, export_id, **kw_tls)
            if not ok:
                raise OperationFailedError(f"RemoveExport({export_id}) failed: {raw}")
            sleep(2)
            ok, exports, _ = show_exports(client, target, **kw_tls)
            remaining_ids = [e.get("exportId", e.get("export_id")) for e in exports]
            if int(export_id) in [int(i) for i in remaining_ids if i is not None]:
                raise OperationFailedError(
                    f"Export {export_id} still present after RemoveExport"
                )
            # gRPC remove succeeded — also drop the ceph export object if we created it.
            if created_path and created_path in extra_export_paths:
                _delete_ceph_nfs_export(client, nfs_name, created_path)
                extra_export_paths.remove(created_path)
            log.info(
                "RemoveExport(%s) succeeded; remaining=%s", export_id, remaining_ids
            )

        elif operation == "update_export":
            filename = config.get("export_config_filename", "grpc_update_export.conf")
            content = config.get("export_config_content")
            export_id = config.get("export_id")
            # Flip access type so the update is observable via mount writes.
            new_access = config.get("update_access_type", "RO")
            if not content:
                ok, exports, raw = show_exports(client, target, **kw_tls)
                if not ok or not exports:
                    raise OperationFailedError(
                        f"ShowExports required for update_export: {raw}"
                    )
                export_id = (
                    export_id if export_id is not None else first_export_id(exports)
                )
                if export_id is None:
                    raise OperationFailedError("No export_id for UpdateExport")
                ok, payload, raw = display_export(client, target, export_id, **kw_tls)
                if not ok:
                    raise OperationFailedError(
                        f"DisplayExport({export_id}) failed before update: {raw}"
                    )
                pseudo = (
                    payload.get("pseudoPath")
                    or payload.get("pseudo_path")
                    or config.get("update_pseudo", export_path)
                )
                full_path = payload.get("fullPath") or payload.get("full_path")
                user_id, secret, ceph_path = _resolve_fsal_creds(
                    client, nfs_name, export_path, config
                )
                if not full_path:
                    full_path = ceph_path
                elif not str(full_path).startswith("/"):
                    full_path = f"/{full_path}"
                content = _build_ceph_export_block(
                    export_id=int(export_id),
                    pseudo=pseudo,
                    fs_name=fs_name,
                    user_id=user_id,
                    secret=secret,
                    access_type=new_access,
                    path=full_path,
                )
            else:
                # Suite-supplied block: keep export_id aligned with Export_Id in file.
                id_match = re.search(r"Export_Id\s*=\s*(\d+)", content or "")
                if id_match and export_id is None:
                    export_id = int(id_match.group(1))
            if config.get("export_config_path"):
                file_path = config["export_config_path"]
                _write_export_config(nfs_node, file_path, content)
            else:
                file_path = _stage_export_config(nfs_node, nfs_name, filename, content)
            # IBMCEPH-22737: use EXPORT(Export_Id=<id>), not bare EXPORT.
            expression = _export_expression_for_id(
                export_id, config.get("export_expression")
            )
            ok, raw = update_export(client, target, file_path, expression, **kw_tls)
            if not ok:
                raise OperationFailedError(f"UpdateExport failed: {raw}")
            sleep(2)
            ok, exports, _ = show_exports(client, target, **kw_tls)
            if not ok:
                raise OperationFailedError("ShowExports after UpdateExport failed")
            if export_id is None and exports:
                export_id = first_export_id(exports)
            if export_id is None:
                raise OperationFailedError(
                    "UpdateExport succeeded but no export_id to verify"
                )
            ok, payload, raw = display_export(client, target, export_id, **kw_tls)
            if not ok:
                raise OperationFailedError(
                    f"DisplayExport after UpdateExport failed: {raw}"
                )
            shown_id = payload.get("exportId", payload.get("export_id"))
            if shown_id is not None and int(shown_id) != int(export_id):
                raise OperationFailedError(
                    f"DisplayExport after update returned export_id={shown_id}, "
                    f"expected {export_id}: {raw}"
                )
            if not (
                payload.get("pseudoPath")
                or payload.get("pseudo_path")
                or payload.get("fullPath")
                or payload.get("full_path")
            ):
                raise OperationFailedError(
                    f"DisplayExport after UpdateExport missing path fields: {raw}"
                )
            # DisplayExport often omits Access_Type — prove RO via mount write.
            if str(new_access).upper() == "RO" and config.get(
                "verify_ro_after_update", True
            ):
                probe = f"{nfs_mount}/grpc_ro_probe"
                out, _ = client.exec_command(
                    sudo=True,
                    cmd=(
                        f"dd if=/dev/zero of={probe} bs=4k count=1 oflag=dsync "
                        f"2>/dev/null; echo __EC:$?"
                    ),
                    check_ec=False,
                )
                if "__EC:0" in (out or ""):
                    raise OperationFailedError(
                        "UpdateExport claimed success but mount still allows writes "
                        f"(Access_Type={new_access} not effective)"
                    )
                client.exec_command(sudo=True, cmd=f"rm -f {probe}", check_ec=False)
            log.info(
                "UpdateExport verified export_id=%s access=%s keys=%s",
                export_id,
                new_access,
                list(payload.keys()),
            )
            # Restore RW so later shared-suite cases keep a writable mount.
            if str(new_access).upper() != "RW" and config.get(
                "restore_access_after_update", True
            ):
                restore_full = (
                    payload.get("fullPath") or payload.get("full_path") or "/"
                )
                if not str(restore_full).startswith("/"):
                    restore_full = f"/{restore_full}"
                restore_user, restore_secret, restore_ceph_path = _resolve_fsal_creds(
                    client, nfs_name, export_path, config
                )
                if restore_full in ("", "/"):
                    restore_full = restore_ceph_path
                restore = _build_ceph_export_block(
                    export_id=int(export_id),
                    pseudo=payload.get("pseudoPath")
                    or payload.get("pseudo_path")
                    or export_path,
                    fs_name=fs_name,
                    user_id=restore_user,
                    secret=restore_secret,
                    access_type="RW",
                    path=restore_full,
                )
                restore_path = _stage_export_config(
                    nfs_node, nfs_name, "grpc_restore_export.conf", restore
                )
                ok_r, raw_r = update_export(
                    client, target, restore_path, expression, **kw_tls
                )
                if not ok_r:
                    # Soft-log when this case also destroys NFS; hard-fail in shared mode.
                    if shared_mode:
                        raise OperationFailedError(
                            "UpdateExport RO check passed but failed to restore "
                            f"Access_Type=RW for shared suite: {raw_r}"
                        )
                    log.warning(
                        "Failed to restore Access_Type=RW after UpdateExport: %s",
                        raw_r,
                    )
                else:
                    log.info("Restored Access_Type=RW on export_id=%s", export_id)
                    sleep(int(config.get("restore_rw_settle_sleep", 3)))
                    if shared_mode and not _remount_nfs_export(
                        client,
                        nfs_server,
                        export_path,
                        nfs_mount,
                        nfs_version,
                        nfs_port,
                    ):
                        raise OperationFailedError(
                            f"Remount {nfs_mount} after restoring RW failed"
                        )
                    # Prove RW for later shared-suite mounts (ClientMgr touch).
                    if shared_mode and config.get("verify_rw_after_restore", True):
                        if not _probe_export_writable(
                            client,
                            nfs_mount,
                            attempts=int(config.get("rw_probe_attempts", 5)),
                            sleep_s=int(config.get("rw_probe_sleep", 2)),
                        ):
                            raise OperationFailedError(
                                f"Access_Type=RW restore reported success but "
                                f"{nfs_mount} still not writable"
                            )
                        log.info("Verified writable mount after RW restore: %s", nfs_mount)

        # ---- ClientMgr -----------------------------------------------------
        elif operation == "show_clients_mgr":
            if len(clients) > 1:
                additional_mounts = _setup_additional_mounts(
                    clients,
                    nfs_server,
                    export_path,
                    nfs_mount,
                    nfs_version,
                    nfs_port,
                )
            sleep(int(config.get("client_settle_sleep", 10)))
            ok, mgr_clients, raw = show_clients(client, target, **kw_tls)
            if not ok:
                raise OperationFailedError(f"ClientMgr.ShowClients failed: {raw}")
            if not mgr_clients and not config.get("allow_empty_clients", False):
                raise OperationFailedError(
                    f"ClientMgr.ShowClients returned no clients with mounts: {raw}"
                )
            log.info(
                "ClientMgr.ShowClients count=%s: %s", len(mgr_clients), mgr_clients
            )

        elif operation == "add_client":
            ipaddr = config.get("client_ip", clients[-1].ip_address)
            ok, raw = add_client(client, target, ipaddr, **kw_tls)
            if not ok:
                raise OperationFailedError(f"AddClient({ipaddr}) failed: {raw}")

        elif operation == "remove_client":
            ipaddr = config.get("client_ip", clients[-1].ip_address)
            # Drop NFS sessions on that IP first — RemoveClient returns
            # "in use (busy)" while the client still holds a mount.
            for node in clients:
                if _ips_match(ipaddr, node.ip_address):
                    _unmount_nfs_mounts_on_client(node, nfs_mount)
            sleep(int(config.get("remove_client_settle_sleep", 3)))
            # Default prep_add_client=true covers Add→Remove only. Set
            # prep_add_client=false to remove a pre-existing ClientMgr entry.
            if config.get("prep_add_client", True):
                ok, raw = add_client(client, target, ipaddr, **kw_tls)
                if not ok:
                    raise OperationFailedError(
                        f"AddClient({ipaddr}) before RemoveClient failed: {raw}"
                    )
            attempts = int(config.get("remove_client_retries", 4))
            ok, raw = False, ""
            for attempt in range(1, attempts + 1):
                ok, raw = remove_client(client, target, ipaddr, **kw_tls)
                if ok:
                    break
                busy = "busy" in (raw or "").lower() or "in use" in (raw or "").lower()
                if not busy or attempt >= attempts:
                    break
                log.info(
                    "RemoveClient(%s) busy attempt %s/%s; unmount and retry",
                    ipaddr,
                    attempt,
                    attempts,
                )
                for node in clients:
                    if _ips_match(ipaddr, node.ip_address):
                        _unmount_nfs_mounts_on_client(node, nfs_mount)
                sleep(int(config.get("remove_client_retry_sleep", 3)))
            if not ok:
                raise OperationFailedError(f"RemoveClient({ipaddr}) failed: {raw}")

        elif operation == "disconnect_nfsv41_client":
            if len(clients) > 1:
                additional_mounts = _setup_additional_mounts(
                    clients,
                    nfs_server,
                    export_path,
                    nfs_mount,
                    nfs_version,
                    nfs_port,
                )
            sleep(int(config.get("client_settle_sleep", 5)))
            ipaddr = config.get("client_ip", clients[-1].ip_address)
            ok, raw = disconnect_nfsv41_client(client, target, ipaddr, **kw_tls)
            if not ok:
                raise OperationFailedError(
                    f"DisconnectNfsv41Client({ipaddr}) failed: {raw}"
                )
            try:
                payload = json.loads(raw or "")
            except (TypeError, json.JSONDecodeError):
                payload = {}
            destroyed = payload.get("connections_destroyed")
            if destroyed is None:
                destroyed = payload.get("connectionsDestroyed")
            if int(destroyed or 0) < 1 and not config.get(
                "allow_zero_disconnects", False
            ):
                raise OperationFailedError(
                    f"DisconnectNfsv41Client({ipaddr}) destroyed {destroyed} "
                    f"connections: {raw}"
                )
            # Remount when we disconnected the primary grpcurl client mount.
            if config.get("remount_after_disconnect", True) and _ips_match(
                ipaddr, client.ip_address
            ):
                if not _remount_nfs_export(
                    client,
                    nfs_server,
                    export_path,
                    nfs_mount,
                    nfs_version,
                    nfs_port,
                ):
                    if shared_mode:
                        raise OperationFailedError(
                            f"Remount of {nfs_mount} after DisconnectNfsv41Client "
                            "failed (shared suite needs a live mount)"
                        )
                    log.warning(
                        "Remount of %s after DisconnectNfsv41Client failed",
                        nfs_mount,
                    )
                else:
                    log.info("Remounted %s after DisconnectNfsv41Client", nfs_mount)

        # ---- nfsAdmin / IdMapper -------------------------------------------
        elif operation in ADMIN_EMPTY_OPS:
            rpc_name = ADMIN_EMPTY_OPS[operation]
            # ReReadConfig can briefly drop the gRPC stream (Unavailable/EOF).
            default_retries = 3 if operation == "reread_config" else 1
            attempts = int(config.get("admin_rpc_retries", default_retries))
            ok, raw = False, ""
            for attempt in range(1, attempts + 1):
                ok, raw = admin_rpc(client, target, rpc_name, **kw_tls)
                if ok:
                    break
                if attempt < attempts and _is_transient_grpc_error(raw):
                    log.info(
                        "nfsAdmin.%s transient failure attempt %s/%s: %s",
                        rpc_name,
                        attempt,
                        attempts,
                        raw,
                    )
                    sleep(attempt * 2)
                    continue
                break
            if not ok:
                raise OperationFailedError(f"nfsAdmin.{rpc_name} failed: {raw}")

        elif operation == "trim_enable":
            data = json.dumps({"enable": True})
            ok, raw = admin_rpc(
                client, target, "TrimEnableDisable", data=data, **kw_tls
            )
            if not ok:
                raise OperationFailedError(
                    f"TrimEnableDisable(enable=true) failed: {raw}"
                )

        elif operation == "trim_disable":
            data = json.dumps({"enable": False})
            ok, raw = admin_rpc(
                client, target, "TrimEnableDisable", data=data, **kw_tls
            )
            if not ok:
                raise OperationFailedError(
                    f"TrimEnableDisable(enable=false) failed: {raw}"
                )

        elif operation == "malloc_trace":
            filename = config.get("malloc_trace_file", "/tmp/ganesha_malloc_trace.out")
            data = json.dumps({"filename": filename})
            ok, raw = admin_rpc(client, target, "MallocTrace", data=data, **kw_tls)
            if not ok:
                raise OperationFailedError(f"MallocTrace failed: {raw}")

        elif operation == "shutdown":
            ok, raw = admin_rpc(client, target, "ShutdownGanesha", **kw_tls)
            if not ok:
                raise OperationFailedError(f"ShutdownGanesha failed: {raw}")

        # ---- Stats ---------------------------------------------------------
        elif operation == "export_stats_smoke":
            client.exec_command(
                sudo=True,
                cmd=f"dd if=/dev/zero of={nfs_mount}/grpc_stats_io bs=4k count=32 "
                "oflag=dsync 2>/dev/null",
                check_ec=False,
            )
            sleep(2)
            ok, exports, raw = show_exports(client, target, **kw_tls)
            if not ok:
                raise OperationFailedError(f"ShowExports failed: {raw}")
            export_id = config.get("export_id", first_export_id(exports))
            ok, raw = export_stats(client, target, "StatusStats", **kw_tls)
            if not ok:
                raise OperationFailedError(f"StatusStats failed: {raw}")
            if export_id is not None:
                ok, raw = export_stats(
                    client,
                    target,
                    config.get("export_stats_rpc", "GetNFSv41IO"),
                    export_id=export_id,
                    **kw_tls,
                )
                if not ok:
                    raise OperationFailedError(
                        f"ExportStats IO RPC failed for export {export_id}: {raw}"
                    )
                try:
                    io_payload = json.loads(raw or "")
                except (TypeError, json.JSONDecodeError):
                    io_payload = {}
                if not _write_counters_positive(io_payload):
                    raise OperationFailedError(
                        f"ExportStats IO RPC returned no write counters after I/O: {raw}"
                    )
            ok, raw = export_stats(client, target, "GetNFSIO", **kw_tls)
            if not ok:
                raise OperationFailedError(f"GetNFSIO failed: {raw}")
            log.info("ExportStats smoke passed")

        elif operation == "client_stats_smoke":
            client.exec_command(
                sudo=True,
                cmd=f"dd if=/dev/zero of={nfs_mount}/grpc_client_stats_io bs=4k "
                "count=32 oflag=dsync 2>/dev/null",
                check_ec=False,
            )
            sleep(2)
            ipaddr = config.get("client_ip", client.ip_address)
            ok, raw = client_stats(
                client,
                target,
                config.get("client_stats_rpc", "GetNFSv41IO"),
                ipaddr,
                **kw_tls,
            )
            if not ok:
                raise OperationFailedError(f"ClientStats failed for {ipaddr}: {raw}")
            try:
                stats_payload = json.loads(raw or "")
            except (TypeError, json.JSONDecodeError):
                stats_payload = {}
            if not _write_counters_positive(stats_payload):
                raise OperationFailedError(
                    f"ClientStats returned no write counters after I/O for "
                    f"{ipaddr}: {raw}"
                )
            log.info("ClientStats smoke passed for %s", ipaddr)

        # ---- ClusterMembers / FakeRecall / CacheMgr / QosMgr --------------
        elif operation == "show_cluster_members":
            ok, ipaddrs, raw = show_cluster_members(client, target, **kw_tls)
            if not ok:
                raise OperationFailedError(f"ShowClusterMembers failed: {raw}")
            log.info("ShowClusterMembers ipaddrs=%s", ipaddrs)

        elif operation == "set_cluster_members":
            members = config.get("cluster_members")
            if not members:
                members = [nfs_ip]
            if isinstance(members, str):
                members = [m.strip() for m in members.split(",") if m.strip()]
            members = [str(m) for m in members]
            if not members:
                raise ConfigError("set_cluster_members requires at least one IP")
            ok, raw = set_cluster_members(client, target, members, **kw_tls)
            if not ok:
                raise OperationFailedError(f"SetClusterMembers failed: {raw}")
            ok, shown, raw = show_cluster_members(client, target, **kw_tls)
            if not ok:
                raise OperationFailedError(
                    f"ShowClusterMembers after set failed: {raw}"
                )
            missing = [
                m
                for m in members
                if not any(_ips_match(m, shown_ip) for shown_ip in shown)
            ]
            if missing:
                raise OperationFailedError(
                    f"SetClusterMembers did not stick; missing={missing} "
                    f"requested={members} shown={shown}"
                )
            log.info("SetClusterMembers verified members=%s shown=%s", members, shown)

        elif operation == "fake_recall":
            # FakeRecall needs a live NFSv4 client id; settle after mount.
            sleep(int(config.get("client_settle_sleep", 5)))
            client_id = config.get("client_id")
            if client_id is None:
                ok, client_ids, raw = get_client_ids(client, target, **kw_tls)
                if not ok:
                    raise OperationFailedError(f"GetClientIds failed: {raw}")
                if not client_ids:
                    if config.get("skip_if_no_client_id", True):
                        # Skip is intentional (rc=-1); do not treat as PASS.
                        log.info("SKIP: fake_recall — no NFS client IDs available yet")
                        rc = -1
                        client_id = None
                    else:
                        raise OperationFailedError(
                            "FakeRecall requires a client_id and none were found"
                        )
                else:
                    client_id = client_ids[0]
            if client_id is not None:
                ok, raw = fake_recall(client, target, client_id, **kw_tls)
                if not ok:
                    raise OperationFailedError(
                        f"FakeRecall({client_id}) failed: {raw}"
                    )
                log.info("FakeRecall client_id=%s succeeded", client_id)

        elif operation == "cache_mgr_smoke":
            # Populate idmapper cache (replaces legacy ShowIdMapperService).
            client.exec_command(
                sudo=True,
                cmd=(
                    f"dd if=/dev/zero of={nfs_mount}/grpc_cachemgr_io bs=4k "
                    f"count=8 oflag=dsync 2>/dev/null; "
                    f"ls -la {nfs_mount}/grpc_cachemgr_io"
                ),
                check_ec=False,
            )
            sleep(int(config.get("idmapper_settle_sleep", 3)))
            rpcs = config.get("cache_mgr_rpcs", list(CACHE_MGR_SHOW_RPCS))
            require_rpc = config.get("require_entries_rpc", "ShowIdMapperUsers")
            min_entries = int(config.get("min_entries", 1))
            for rpc_name in rpcs:
                ok, payload, raw = cache_mgr_rpc(client, target, rpc_name, **kw_tls)
                if not ok:
                    raise OperationFailedError(f"CacheMgr.{rpc_name} failed: {raw}")
                entries = payload.get("entries") or []
                if not isinstance(entries, list):
                    raise OperationFailedError(
                        f"CacheMgr.{rpc_name} entries is not a list: {raw}"
                    )
                if rpc_name == require_rpc and len(entries) < min_entries:
                    raise OperationFailedError(
                        f"CacheMgr.{rpc_name} returned {len(entries)} entries "
                        f"(need >= {min_entries}); refusing timestamp-only/"
                        f"empty idmapper cache as success. raw={raw}"
                    )
                log.info(
                    "CacheMgr.%s ok entries=%s",
                    rpc_name,
                    len(entries) if isinstance(entries, list) else "n/a",
                )

        elif operation == "qos_get_export_bandwidth":
            ok, exports, raw = show_exports(client, target, **kw_tls)
            if not ok:
                raise OperationFailedError(f"ShowExports failed: {raw}")
            export_id = config.get("export_id", first_export_id(exports))
            if export_id is None:
                raise OperationFailedError(
                    "qos_get_export_bandwidth requires an export_id"
                )
            data = json.dumps({"export_id": int(export_id)})
            ok, payload, raw = qos_mgr_rpc(
                client, target, "GetExportBandwidth", data=data, **kw_tls
            )
            if not ok:
                raise OperationFailedError(f"QosMgr.GetExportBandwidth failed: {raw}")
            # Require a structured GetExportBandwidthResponse (status and/or bandwidth).
            if "status" not in payload and "bandwidth" not in payload:
                raise OperationFailedError(
                    f"QosMgr.GetExportBandwidth missing status/bandwidth: {raw}"
                )
            status = payload.get("status") or {}
            log.info(
                "QosMgr.GetExportBandwidth export_id=%s status=%s bandwidth=%s",
                export_id,
                status,
                payload.get("bandwidth"),
            )
            # status.success=false is acceptable when QoS is not enabled for the export.

        else:
            raise ConfigError(f"Unknown operation: {operation}")

        if rc == -1:
            pass  # intentional skip (e.g. fake_recall with no client ids)
        elif operation != "cleanup_shared_nfs":
            log.info(
                "TEST PASSED - gRPC API operation=%s target=%s", operation, target
            )
            rc = 0
        # cleanup_shared_nfs already set rc = 0 above

    except (ConfigError, OperationFailedError) as exc:
        log.error("gRPC API test failed: %s", exc)
        rc = 1
    except Exception as exc:
        log.error("gRPC API test failed with unexpected error: %s", exc)
        import traceback

        log.error(traceback.format_exc())
        rc = 1
    finally:
        try:
            _cleanup_additional_mounts(additional_mounts)
            # Remove only extras created by this case (keep shared NFS cluster).
            # Use live cleanup_nfs (may be cleared after cleanup_shared_nfs body).
            if (not cleanup_nfs) and (extra_export_ids or extra_export_paths):
                try:
                    kw_tls_cleanup = kw_tls
                    if kw_tls_cleanup is None:
                        transport = setup_grpc_transport(
                            config, clients, installer, nfs_name
                        )
                        kw_tls_cleanup = grpc_invoke_kwargs(transport)
                    tracked_ids = [int(eid) for eid in list(extra_export_ids)]
                    for eid in list(extra_export_ids):
                        ok_rm, raw_rm = remove_export(
                            client, target, eid, **kw_tls_cleanup
                        )
                        log.info(
                            "Extra export cleanup id=%s ok=%s raw=%s",
                            eid,
                            ok_rm,
                            (raw_rm or "")[:200],
                        )
                        if not ok_rm:
                            log.warning(
                                "gRPC RemoveExport(%s) during cleanup failed; "
                                "will try ceph nfs export delete for tracked paths",
                                eid,
                            )
                    for path in list(extra_export_paths):
                        _delete_ceph_nfs_export(client, nfs_name, path)
                    # Shared suite: leftover exports poison later cases — fail hard.
                    if shared_mode and tracked_ids:
                        ok_s, exports_left, raw_s = show_exports(
                            client, target, **kw_tls_cleanup
                        )
                        if not ok_s:
                            shared_cleanup_failed = True
                            log.error(
                                "ShowExports after extra-export cleanup failed: %s",
                                raw_s,
                            )
                        else:
                            left_ids = {
                                int(i)
                                for i in (
                                    e.get("exportId", e.get("export_id"))
                                    for e in exports_left
                                )
                                if i is not None
                            }
                            lingering = [i for i in tracked_ids if i in left_ids]
                            if lingering:
                                shared_cleanup_failed = True
                                log.error(
                                    "Shared-suite export cleanup incomplete; "
                                    "still present export_ids=%s",
                                    lingering,
                                )
                except Exception as exc:
                    if shared_mode:
                        shared_cleanup_failed = True
                        log.error("Shared-suite extra-export cleanup failed: %s", exc)
                    else:
                        log.warning("Extra-export cleanup error (non-fatal): %s", exc)
            try:
                nfs_log_parser(client=client, nfs_node=nfs_nodes, nfs_name=nfs_name)
            except Exception as exc:
                log.warning("nfs_log_parser error (non-fatal): %s", exc)
            if cleanup_nfs and operation != "shutdown":
                cleanup_cluster(
                    client, nfs_mount, nfs_name, nfs_export, nfs_nodes=nfs_node
                )
        except Exception as exc:
            log.warning("Cleanup error (non-fatal): %s", exc)
        if shared_cleanup_failed and rc == 0:
            log.error(
                "Marking test FAILED: shared-suite export cleanup left lingering exports"
            )
            rc = 1

    return rc
