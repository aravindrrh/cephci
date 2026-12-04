"""RTC 379269: showmount -e must not crash Ganesha on an unresolved hostname.

Gerrit 1262974. A CLIENT hostname that fails getaddrinfo was still linked as a
PROTO_CLIENT with str=NULL. MOUNTPROC_EXPORT (showmount -e) then crashed in
proc_export() at gsh_strdup(client->str).

The export must also allow the showmount caller with NFSv3. A lone unresolved
hostname is skipped by the access check and does not crash. This test adds
that hostname together with Clients=* so the NULL entry is walked.

mmnfs export add updates the CES config, which Ganesha reads on startup.
The test restarts nfs-ganesha after the export is created so that config loads.

Pass: the lookup failure is logged, showmount -e exits 0, and the post-restart
ganesha.nfsd keeps the same pid. A crash fails the test.
"""

import shlex
import time

from cli.exceptions import ConfigError, OperationFailedError
from tests.nfs.lib.nfs_ganesha_deploy import MMFS_BIN, resolve_ganesha_node
from tests.nfs.lib.upstream_gpfs_nfs_setup import (
    deploy_gpfs_scale,
    should_skip_deployment,
)
from utility.log import Log

log = Log(__name__)

DEFAULT_NFS_EXPORT = "/ibm/scale_volume/hostname-dir"
DEFAULT_BAD_CLIENT = "no-such-host.invalid"
# Durable suite export. Never remove this path.
PROTECTED_EXPORT = "/ibm/scale_volume/export1"


def _exec(node, cmd, timeout=600):
    """Run a remote command and return (stdout, stderr, exit code)."""
    log.info("[%s] %s", node.hostname, cmd)
    out, err, rc, _duration = node.exec_command(
        cmd=cmd,
        sudo=True,
        check_ec=False,
        verbose=True,
        timeout=timeout,
    )
    return out or "", err or "", rc


def _validate_export(nfs_export):
    """Reject the filesystem root and the suite's durable export."""
    path = (nfs_export or "").strip().rstrip("/")
    if not path.startswith("/ibm/") or path.count("/") < 3:
        raise ConfigError(
            f"nfs_export must be a directory under /ibm/<fs>/, got {nfs_export!r}"
        )
    if path in ("/ibm/scale_volume", PROTECTED_EXPORT):
        raise ConfigError(f"refusing to create or remove protected path {path}")
    return path


def _node0_ip(ceph_cluster):
    """IP of the cluster node named node-0. showmount must not use the CES address."""
    for node in ceph_cluster.get_nodes():
        names = (
            getattr(node, "vmname", "") or "",
            getattr(node, "vmshortname", "") or "",
            getattr(node, "shortname", "") or "",
            getattr(node, "hostname", "") or "",
        )
        if any(name == "node-0" or name.endswith("-node-0") for name in names):
            log.info(
                "showmount target is node-0 %s (%s)",
                node.vmname,
                node.ip_address,
            )
            return node.ip_address
    raise ConfigError(
        "No node-0 found. showmount must use the node-0 IP, not the CES address."
    )


def _ganesha_pid(node):
    """Return the nfs-ganesha MainPID, or empty when it is not running."""
    out, _err, rc = _exec(node, "systemctl show -p MainPID --value nfs-ganesha")
    pid = out.strip()
    if rc == 0 and pid and pid != "0":
        return pid
    out, _err, _rc = _exec(node, "pidof ganesha.nfsd || true")
    return out.strip().split()[0] if out.strip() else ""


def _ganesha_active(node):
    out, _err, _rc = _exec(node, "systemctl is-active nfs-ganesha")
    return out.strip() == "active"


def _restart_ganesha(node, timeout=180):
    """Restart nfs-ganesha so CES export config is parsed into the daemon."""
    log.info("Restarting nfs-ganesha on %s to load export config", node.hostname)
    out, err, rc = _exec(node, "systemctl restart nfs-ganesha", timeout=timeout)
    if rc != 0:
        raise OperationFailedError(
            f"systemctl restart nfs-ganesha failed on {node.hostname} "
            f"(exit {rc}): {out} {err}"
        )
    pid = ""
    for _attempt in range(12):
        if _ganesha_active(node):
            pid = _ganesha_pid(node)
            if pid:
                log.info("nfs-ganesha is active after restart, pid %s", pid)
                return pid
        _exec(node, "sleep 5")
    state, status_err, _status_rc = _exec(
        node,
        "systemctl status nfs-ganesha --no-pager || "
        "journalctl -u nfs-ganesha --no-pager | tail -80",
        timeout=120,
    )
    raise OperationFailedError(
        f"nfs-ganesha did not become active after restart on {node.hostname}: "
        f"{state} {status_err}"
    )


def _wait_for_lookup_failure(node, bad_client, timeout=90):
    """Poll Ganesha logs for the unresolved-hostname message from add_client()."""
    needle = f"Client ({bad_client}) not found because"
    script = f"""
needle={shlex.quote(needle)}
deadline=$((SECONDS + {int(timeout)}))
while [ "$SECONDS" -lt "$deadline" ]; do
  logs=""
  [ -d /var/log/ganesha ] && logs="$logs /var/log/ganesha"
  [ -f /var/log/ganesha.log ] && logs="$logs /var/log/ganesha.log"
  if [ -n "$logs" ] && grep -R -F -m 5 "$needle" $logs; then
    exit 0
  fi
  if journalctl -u nfs-ganesha --since "15 min ago" --no-pager 2>/dev/null \\
      | grep -F -m 5 "$needle"; then
    exit 0
  fi
  sleep 5
done
echo "lookup-failure log line not found: $needle" >&2
exit 1
"""
    out, err, rc = _exec(
        node, f"bash -lc {shlex.quote(script)}", timeout=timeout + 30
    )
    if rc != 0:
        raise OperationFailedError(
            "Ganesha did not log the unresolved hostname "
            f"({needle}). stdout={out!r} stderr={err!r}"
        )
    log.info("Ganesha logged unresolved client: %s", out.strip().splitlines()[-1])


def _remove_export(node, nfs_export):
    """Drop the test export and its empty directory. Leave export1 alone.

    Runs on both pass and fail. Remove the CES export before starting
    Ganesha: a start while this export is still configured reloads the
    unresolved hostname and can crash the daemon again.
    """
    log.info("Removing export %s", nfs_export)
    out, err, rc = _exec(
        node,
        f"{MMFS_BIN}/mmnfs export remove {shlex.quote(nfs_export)}",
        timeout=600,
    )
    if rc != 0:
        log.warning(
            "mmnfs export remove %s failed (exit %s): %s %s",
            nfs_export,
            rc,
            out,
            err,
        )
    _exec(node, f"rmdir {shlex.quote(nfs_export)} 2>/dev/null || true")
    listed, _err, list_rc = _exec(
        node, f"{MMFS_BIN}/mmnfs export list --nfsdefs {shlex.quote(nfs_export)}"
    )
    if list_rc == 0 and nfs_export in listed:
        return (
            f"export {nfs_export} is still listed after remove: {listed.strip()}"
        )
    # Removal is in the CES config. Restart so the running daemon drops it.
    try:
        _restart_ganesha(node)
    except OperationFailedError as exc:
        log.warning("nfs-ganesha restart after export remove failed: %s", exc)
        if not _ganesha_active(node):
            return f"export {nfs_export} was removed but nfs-ganesha is not active"
    return None


def run(ceph_cluster, **kw):
    """Create a hostname client export, run showmount -e, then remove it.

    Config:
        nfs_export: GPFS directory to export (default /ibm/scale_volume/hostname-dir)
        bad_client: hostname that must not resolve (default no-such-host.invalid)
        skip_deployment: skip Scale deploy when the suite already deployed
    """
    config = kw.get("config") or {}
    nfs_export = _validate_export(config.get("nfs_export") or DEFAULT_NFS_EXPORT)
    bad_client = (config.get("bad_client") or DEFAULT_BAD_CLIENT).strip()
    if not bad_client or any(ch in bad_client for ch in " \t,;*?/"):
        raise ConfigError(
            "bad_client must be a single hostname with no wildcard or comma, "
            f"got {bad_client!r}"
        )

    clients = ceph_cluster.get_nodes("client")
    if not clients:
        raise ConfigError("RTC 379269 requires a node with role 'client'")
    client = clients[0]

    if not should_skip_deployment(config):
        deploy_gpfs_scale(ceph_cluster, config)
    else:
        log.info("skip_deployment set — using the suite Scale cluster")

    server = resolve_ganesha_node(ceph_cluster)
    node0_ip = _node0_ip(ceph_cluster)
    # Set before export add so a failure during add still reaches cleanup.
    remove_export = False
    dir_created = False
    body_error = None

    try:
        out, _err, rc = _exec(server, f"getent hosts {shlex.quote(bad_client)}")
        if rc == 0 and out.strip():
            raise ConfigError(
                f"{bad_client} resolves to {out.strip()!r} on {server.hostname}. "
                "RTC 379269 needs a hostname that getaddrinfo cannot resolve."
            )

        if not _ganesha_active(server):
            raise OperationFailedError(
                f"nfs-ganesha is not active on {server.hostname}"
            )

        out, err, rc = _exec(
            server,
            f"mkdir -p {shlex.quote(nfs_export)} && chmod 755 {shlex.quote(nfs_export)}",
        )
        if rc != 0:
            raise OperationFailedError(
                f"mkdir {nfs_export} failed (exit {rc}): {out} {err}"
            )
        dir_created = True
        # Drop a leftover from a previous failed run before adding our client list.
        _exec(
            server,
            f"{MMFS_BIN}/mmnfs export remove {shlex.quote(nfs_export)} || true",
            timeout=600,
        )
        client_spec = f"{bad_client},*(Access_Type=RO,Protocols=3)"
        remove_export = True
        out, err, rc = _exec(
            server,
            f"{MMFS_BIN}/mmnfs export add {shlex.quote(nfs_export)} "
            f"-c {shlex.quote(client_spec)}",
            timeout=900,
        )
        if rc != 0:
            raise OperationFailedError(
                f"mmnfs export add failed (exit {rc}): {out} {err}"
            )

        listed, list_err, list_rc = _exec(
            server,
            f"{MMFS_BIN}/mmnfs export list --nfsdefs {shlex.quote(nfs_export)}",
        )
        if list_rc != 0 or nfs_export not in listed or bad_client not in listed:
            raise OperationFailedError(
                f"export {nfs_export} clients not visible in mmnfs "
                f"(exit {list_rc}): {listed} {list_err}"
            )

        # mmnfs writes the CES config. Ganesha parses it, including the
        # failing hostname lookup, only when the daemon starts.
        _restart_ganesha(server)
        _wait_for_lookup_failure(server, bad_client)

        time.sleep(20)
        rpc_out, rpc_err, rpc_rc = _exec(server, "rpcinfo -p")
        if rpc_rc != 0 or "100005" not in rpc_out:
            raise OperationFailedError(
                "NFSv3 MOUNT (program 100005) is not registered; "
                f"showmount cannot hit proc_export. {rpc_out} {rpc_err}"
            )

        pid_before = _ganesha_pid(server)
        if not pid_before:
            raise OperationFailedError(
                f"ganesha.nfsd pid missing on {server.hostname} before showmount"
            )
        log.info("ganesha pid before showmount: %s", pid_before)

        out, err, rc = _exec(
            client, "dnf install -y nfs-utils || yum install -y nfs-utils"
        )
        if rc != 0:
            raise OperationFailedError(
                f"nfs-utils install failed on {client.hostname} (exit {rc}): {out} {err}"
            )
        show_out, show_err, show_rc = _exec(
            client,
            f"timeout 60 showmount -e {shlex.quote(node0_ip)}",
            timeout=90,
        )
        # Give a crash handler or CES restart a moment to change the pid.
        _exec(server, "sleep 3")
        pid_after = _ganesha_pid(server)
        active = _ganesha_active(server)
        log.info(
            "showmount exit=%s pid %s -> %s active=%s",
            show_rc,
            pid_before,
            pid_after,
            active,
        )

        if show_rc != 0 or not active or pid_after != pid_before:
            raise OperationFailedError(
                "RTC 379269: showmount -e crashed or failed against "
                f"{node0_ip}:{nfs_export} (exit {show_rc}, "
                f"pid {pid_before} -> {pid_after or 'dead'}). "
                f"stdout={show_out!r} stderr={show_err!r}"
            )
        if nfs_export not in show_out:
            raise OperationFailedError(
                "showmount -e succeeded but did not list "
                f"{nfs_export}. The NULL client entry was not walked. "
                f"stdout={show_out!r}"
            )
        log.info("RTC 379269 showmount check passed for %s", nfs_export)

    except Exception as exc:
        body_error = exc
        raise
    finally:
        # Always remove the test export. A showmount crash must not leave it
        # configured for the rest of the suite.
        cleanup_error = None
        try:
            if remove_export:
                cleanup_error = _remove_export(server, nfs_export)
            elif dir_created:
                _exec(server, f"rmdir {shlex.quote(nfs_export)} 2>/dev/null || true")
        except Exception as exc:
            log.error("export cleanup failed: %s", exc)
            cleanup_error = str(exc)
        if body_error is None and cleanup_error:
            raise OperationFailedError(cleanup_error)

    return 0
