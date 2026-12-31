"""the `hips-sonic` command line.

dev, login, undeploy, secret, update and completion. help, errors and
exit codes behave identically at every level. rich is used only for
runtime output, never for help rendering.
"""

import asyncio
import os
import signal
import sys
from pathlib import Path

import click

# commands whose output would be polluted by (or that manage) the
# update notice
_UPDATE_CHECK_EXCLUDED = frozenset({"completion", "dev", "update"})


def _default_profile() -> str:
    from hips_sonic import _selected_profile

    return _selected_profile()


@click.group()
@click.version_option(package_name="hips-sonic", prog_name="hips-sonic")
@click.pass_context
def cli(ctx):
    """HIPS Sonic: run Python functions and classes on HIPS's serverless GPUs.

    Docs: https://hips.com/docs
    """
    if ctx.invoked_subcommand not in _UPDATE_CHECK_EXCLUDED:
        from hips_sonic.cli.update import start_background_check

        start_background_check()


def _fail(message: str) -> None:
    raise click.ClickException(message)


def _stdin_is_tty() -> bool:
    return sys.stdin.isatty()


# ---------------------------------------------------------------- update


@cli.command()
@click.option("--version", "-V", "version_opt", default=None, help="Target version.")
def update(version_opt):
    """Update hips-sonic to the latest (or a given) version."""
    from hips_sonic.cli import console as ui
    from hips_sonic.cli.update import (
        GITHUB_URL,
        PACKAGE,
        compare_versions,
        current_version,
        fetch_pypi_metadata,
        from_index,
        parse_version,
        run_install,
    )

    current = current_version()
    ui.console.print(f"current version: [white]{current}[/white]")
    if not from_index():
        _fail(
            "this copy did not come from PyPI. Update it with:\n"
            f"  pip install --upgrade --force-reinstall {GITHUB_URL}"
        )

    with ui.console.status("[dim]checking pypi ...[/dim]"):
        try:
            latest, releases = fetch_pypi_metadata()
        except (ConnectionError, RuntimeError) as exc:
            _fail(str(exc))

    target = version_opt or latest
    if target not in releases:
        _fail(f"version '{target}' not found on pypi")
    if current == target:
        ui.console.print(f"already on [white]{target}[/white], nothing to do")
        return
    if (
        current != "unknown"
        and compare_versions(parse_version(target), parse_version(current)) < 0
    ):
        ui.warn(f"downgrading from {current} to {target}")

    with ui.console.status(f"[dim]installing {PACKAGE} {target} ...[/dim]"):
        try:
            run_install(target)
        except Exception as exc:  # noqa: BLE001 - surface installer errors cleanly
            _fail(str(exc))
    ui.success(f"updated to [white]{target}[/white]")


# ---------------------------------------------------------------- deploy


@cli.command(context_settings={"ignore_unknown_options": True})
@click.argument("args", nargs=-1, type=click.UNPROCESSED)
def deploy(args):
    """Not in this version: deployed apps arrive in a later one."""
    from hips_sonic.apps.errors import DEPLOY_LATER

    _fail(f"deploy is not offered yet: {DEPLOY_LATER}")


# ------------------------------------------------------------------- dev


@cli.command()
@click.argument("target", default=".", type=click.Path(exists=True, path_type=Path))
@click.option(
    "--entrypoint",
    "entrypoint_selector",
    default=None,
    help="Select a registered entry hook as module:function.",
)
@click.option(
    "--once",
    is_flag=True,
    help="Run the entry hook once, then exit.",
)
@click.option("--rm", "remove", is_flag=True, help="Delete the endpoints on exit.")
def dev(target, once, entrypoint_selector, remove):
    """Start an interactive dev session for TARGET (default: cwd).

    Starts an endpoint for each queue and API resource on HIPS's GPUs,
    runs an optional @hips_sonic.local_entrypoint and watches the project
    for file changes. On exit the endpoints are kept with 0 workers, so the
    next run skips the image copy; --rm deletes them.
    """
    import logging

    from hips_sonic.apps.context import DEV_SESSION_ENV
    from hips_sonic.apps.dev import DevSession
    from hips_sonic.apps.discovery import discover_apps, resolve_project
    from hips_sonic.apps.entrypoint import (
        _clear_entrypoints,
        _restore_entrypoints,
        get_entrypoints,
        run_entrypoint,
        select_entrypoint,
    )
    from hips_sonic.apps.guard import Guard
    from hips_sonic.apps.utils.names import dev_endpoint_name
    from hips_sonic.apps.watch import FileWatcher
    from hips_sonic.cli import console as ui

    logging.getLogger("hips_sonic.apps").setLevel(logging.WARNING)

    try:
        project = resolve_project(target)
    except Exception as exc:
        _fail(str(exc))

    os.environ[DEV_SESSION_ENV] = "1"

    def _scan():
        previous_entrypoints = get_entrypoints()
        _clear_entrypoints()
        try:
            apps = discover_apps(project.target, strict=True)
            entrypoint = select_entrypoint(entrypoint_selector)
        except BaseException:
            _restore_entrypoints(previous_entrypoints)
            raise
        return apps, entrypoint

    try:
        apps, entrypoint = _scan()
    except Exception as exc:
        _fail(str(exc))

    def _all_resource_names(app_list) -> list:
        return [handle.spec.name for a in app_list for handle in a.resources.values()]

    def _table_rows(session: "DevSession") -> list:
        rows = []
        for a in session.apps:
            for handle in a.resources.values():
                spec = handle.spec
                hardware = ",".join(spec.gpu or ["any"])
                endpoint_id = session._endpoints.get(
                    dev_endpoint_name(a.name, spec.name), ""
                )
                rows.append((spec.name, spec.kind.value, hardware, endpoint_id))
        return rows

    # daemon stdin reader: a blocked readline must never keep the
    # process alive after ctrl-c (executor threads are joined at
    # loop shutdown; a daemon thread is not)
    import queue as _queue
    import threading

    stdin_lines: "_queue.Queue[str]" = _queue.Queue()

    def _stdin_reader() -> None:
        for line in sys.stdin:
            stdin_lines.put(line)
        stdin_lines.put("")  # eof marker

    threading.Thread(target=_stdin_reader, daemon=True).start()

    async def _wait_for_rerun(watcher: "FileWatcher") -> str:
        """race the enter key against a file change."""
        eof = False
        while True:
            if watcher.changed():
                return "changed"
            if not eof:
                try:
                    line = stdin_lines.get_nowait()
                    if line == "":
                        # piped stdin / ci: no interactive re-runs,
                        # keep watching files only
                        eof = True
                    else:
                        return "enter"
                except _queue.Empty:
                    # no keypress this tick; fall through to the sleep
                    pass
            await asyncio.sleep(0.5)

    # set by a second stop signal: teardown stops waiting for a running
    # entrypoint
    force_stop = asyncio.Event()
    # once teardown starts, signals leave it to finish
    tearing_down = False

    async def _run_entrypoint_cancellable(fn, stopping) -> None:
        """run user code without blocking the event loop.

        cancellation waits for the entrypoint to finish so its remote
        calls cannot race with session teardown, unless a second stop
        signal forces teardown first.
        """
        loop = asyncio.get_running_loop()
        done: asyncio.Future[None] = loop.create_future()

        def _finish(exc: "BaseException | None") -> None:
            if done.done():
                return
            if exc is None:
                done.set_result(None)
            else:
                done.set_exception(exc)

        def _report(exc: "BaseException | None") -> None:
            try:
                loop.call_soon_threadsafe(_finish, exc)
            except RuntimeError:
                # a forced stop closed the loop while this entrypoint ran
                pass

        def _runner() -> None:
            try:
                run_entrypoint(fn)
            # entrypoint control-flow exceptions must reach the loop,
            # not die on this thread
            except (Exception, KeyboardInterrupt, SystemExit) as exc:
                # bind the exception now: `as exc` is unbound once the
                # except block exits, before the loop callback runs
                _report(exc)
            else:
                _report(None)

        # daemon: a forced stop must not leave process exit waiting on
        # a long remote call
        threading.Thread(target=_runner, daemon=True).start()
        try:
            return await asyncio.shield(done)
        except asyncio.CancelledError:
            # a call still waiting on an image copy ends at once
            stopping.set()
            await _settle_after_stop(done)
            raise

    async def _settle_after_stop(done: "asyncio.Future[None]") -> None:
        """after a stop, wait for the still-running entrypoint so its remote
        calls cannot race teardown, unless a second signal forces the stop."""
        if done.done():
            _discard_result(done)
            return
        forced = asyncio.ensure_future(force_stop.wait())
        await asyncio.wait({done, forced}, return_when=asyncio.FIRST_COMPLETED)
        forced.cancel()
        done.add_done_callback(_discard_result)

    def _install_stop_signals() -> None:
        """stop cleanly on sigint and sigterm.

        python only turns sigint into KeyboardInterrupt when it was not
        ignored at startup, and shells start background jobs with sigint
        ignored; sigterm has no handler at all. without these a stopped
        session would leave its endpoints running. the first signal
        cancels the session (teardown releases the endpoints), the second
        stops waiting for a running entrypoint. signals during teardown
        are ignored so every endpoint still gets released.
        """
        loop = asyncio.get_running_loop()
        task = asyncio.current_task()
        stopping = False

        def _on_signal() -> None:
            nonlocal stopping
            if tearing_down:
                # cancelling teardown would skip the remaining endpoints
                return
            if stopping:
                force_stop.set()
            else:
                stopping = True
                task.cancel()

        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, _on_signal)
            except (NotImplementedError, RuntimeError, ValueError):
                # windows event loops have no signal handlers; ctrl-c
                # still raises KeyboardInterrupt there
                pass

    async def _session() -> int:
        nonlocal apps, entrypoint, tearing_down
        ui.set_name_width(_all_resource_names(apps))
        session = DevSession(
            apps, events=ui.DevEvents(), remove=remove, guard=Guard()
        )
        watcher = FileWatcher([project.source_root])

        ui.dev_banner([a.name for a in apps], str(project.target.name))
        _install_stop_signals()
        try:
            await session.start()
            ui.resources_table(_table_rows(session))
            while True:
                if entrypoint is not None:
                    ui.entrypoint_header(getattr(entrypoint, "__name__", ""))
                    with ui.Timer() as t:
                        try:
                            await _run_entrypoint_cancellable(
                                entrypoint, session.stopping
                            )
                            ui.entrypoint_success(t.so_far)
                        except asyncio.CancelledError:
                            raise
                        except Exception as exc:
                            ui.entrypoint_failure(t.so_far, str(exc))
                            if once:
                                return 1
                if once:
                    return 0
                reload_failed = False
                while True:
                    reason = await _wait_for_rerun(watcher)
                    if reason == "changed":
                        ui.reload_banner(str(project.target.name))
                        try:
                            apps, entrypoint = _scan()
                        except Exception as exc:
                            ui.error(f"reload failed: {exc}; keeping current endpoints")
                            reload_failed = True
                            continue
                        ui.set_name_width(_all_resource_names(apps))
                        await session.refresh(apps)
                        reload_failed = False
                    if not reload_failed:
                        break
        finally:
            tearing_down = True
            events = ui.CleanupEvents()
            try:
                await session.stop(events=events)
            finally:
                events.close()

    try:
        sys.exit(asyncio.run(_session()))
    except (KeyboardInterrupt, EOFError, asyncio.CancelledError):
        ui.console.print()
    except Exception as exc:  # noqa: BLE001 - surface engine errors cleanly
        raise click.ClickException(str(exc)) from exc


@cli.command()
@click.argument("shell", type=click.Choice(["bash", "zsh", "fish"]))
def completion(shell):
    """Print the shell completion script for SHELL.

    Add this to your shell profile: eval "$(hips-sonic completion zsh)"
    """
    from click.shell_completion import get_completion_class

    complete = get_completion_class(shell)(
        cli, {}, "hips-sonic", "_HIPS_SONIC_COMPLETE"
    )
    click.echo(complete.source())


def _discard_result(future: "asyncio.Future[None]") -> None:
    """mark an abandoned entrypoint's error as retrieved, so asyncio does
    not log it as never retrieved."""
    if not future.cancelled():
        future.exception()


# ----------------------------------------------------------------- login


@cli.command()
@click.option(
    "--no-open", is_flag=True, help="Print the url instead of opening a browser."
)
@click.option(
    "--api-key",
    "api_key_opt",
    default=None,
    help="Store this API key directly (skips the browser).",
)
@click.option(
    "--profile",
    default=_default_profile,
    show_default="HIPS_PROFILE, else default",
    help="Credential profile.",
)
def login(no_open, api_key_opt, profile):
    """Sign in to HIPS and store an API key.

    Opens the HIPS Console's API key page, then asks you to paste the key
    it shows, and checks it with HIPS before storing it in
    ~/.hips/sonic/config.toml. Pass --api-key to store a key directly, or
    set HIPS_API_KEY instead of signing in. Command arguments can appear
    in shell history and process listings.
    """
    from rich.markup import escape

    from hips_sonic.apps.auth import LoginError, browser_login
    from hips_sonic.cli import console as ui
    from hips_sonic.cli.config import CREDENTIAL_FILE_SHOWN, set_credentials

    if api_key_opt:
        try:
            set_credentials(api_key_opt, profile=profile, overwrite=True)
        except ValueError as exc:
            _fail(str(exc))
        ui.success(f"credentials saved to [dim]{CREDENTIAL_FILE_SHOWN}[/dim]")
        return

    if not _stdin_is_tty():
        _fail(
            "hips-sonic login needs an interactive terminal to paste the API "
            "key. Set HIPS_API_KEY, run hips-sonic login --api-key YOUR_KEY, "
            f"or add the key to {CREDENTIAL_FILE_SHOWN}."
        )

    def _show_url(url: str) -> None:
        ui.console.print()
        ui.console.print(" [white]create an API key in the HIPS Console:[/white]")
        ui.console.print(f" [accent.light][link={url}]{url}[/link][/accent.light]")
        ui.console.print(" [dim]then paste the key here[/dim]")
        ui.console.print()
        if not no_open:
            click.launch(url)

    def _prompt_key() -> str:
        return click.prompt(
            "paste API key", hide_input=True, default="", show_default=False
        )

    def _rejected(reason: str) -> None:
        ui.console.print(f" [dim]{escape(reason)}, try again[/dim]")

    try:
        api_key = asyncio.run(
            browser_login(
                prompt_key=_prompt_key, on_url=_show_url, on_rejected=_rejected
            )
        )
        set_credentials(api_key, profile=profile, overwrite=True)
    except (LoginError, ValueError, OSError) as exc:
        _fail(str(exc))
    ui.success(f"signed in, credentials saved to [dim]{CREDENTIAL_FILE_SHOWN}[/dim]")


# ---------------------------------------------------------------- secret


@cli.group()
def secret():
    """Manage workspace secrets (encrypted env values)."""


@secret.command(name="add")
@click.argument("name", required=False)
@click.option("--value", default=None, help="Secret value (prompted if omitted).")
@click.option("--description", default="", help="Optional description.")
def secret_add(name, value, description):
    """Create a secret. Reference it with hips_sonic.Secret(NAME).

    Prompts for anything not provided: bare `hips-sonic secret add` asks
    for name and value, `hips-sonic secret add NAME` asks for just the value.
    """
    from hips_sonic.apps.api import AppsApiClient
    from hips_sonic.apps.secret import Secret
    from hips_sonic.cli import console as ui

    if name is None:
        name = click.prompt("name")
    try:
        Secret(name)
    except Exception as exc:  # noqa: BLE001 - the name's rule, before the value
        raise click.ClickException(str(exc)) from exc
    if value is None:
        value = click.prompt("value", hide_input=True)

    try:
        asyncio.run(AppsApiClient().create_secret(name, value, description))
    except Exception as exc:  # noqa: BLE001 - surface engine errors cleanly
        raise click.ClickException(str(exc)) from exc
    ui.success(
        f"secret [white]{name}[/white] created, "
        f'[dim]use hips_sonic.Secret("{name}")[/dim]'
    )


@secret.command(name="list")
def secret_list():
    """List secret names (values are never shown)."""
    from hips_sonic.apps.api import AppsApiClient
    from hips_sonic.cli import console as ui

    try:
        secrets = asyncio.run(AppsApiClient().list_secrets())
    except Exception as exc:  # noqa: BLE001 - surface engine errors cleanly
        raise click.ClickException(str(exc)) from exc

    if not secrets:
        ui.console.print(
            "\n  no secrets. run [white]hips-sonic secret add <name>[/white]\n"
        )
        return
    ui.console.print()
    width = max(len(s["name"]) for s in secrets)
    for entry in sorted(secrets, key=lambda s: s["name"]):
        description = entry.get("description") or ""
        ui.console.print(
            f"  [white]{entry['name']:<{width}}[/white]  [dim]{description}[/dim]"
        )
    ui.console.print()


@secret.command(name="delete")
@click.argument("name")
@click.option("--yes", "-y", is_flag=True, help="Skip the confirmation prompt.")
def secret_delete(name, yes):
    """Delete a secret by name."""
    from hips_sonic.apps.api import AppsApiClient
    from hips_sonic.cli import console as ui

    async def _delete():
        client = AppsApiClient()
        secrets = await client.list_secrets()
        match = next((s for s in secrets if s["name"] == name), None)
        if match is None:
            _fail(f"no secret named '{name}'")
        await client.delete_secret(match["id"])

    if not yes:
        click.confirm(f"delete secret '{name}'?", abort=True)
    try:
        asyncio.run(_delete())
    except click.ClickException:
        raise
    except Exception as exc:  # noqa: BLE001 - surface engine errors cleanly
        raise click.ClickException(str(exc)) from exc
    ui.success(f"deleted secret [white]{name}[/white]")


# -------------------------------------------------------------- undeploy


@cli.command()
@click.option("--app", "-a", "app_name", required=True, help="App name.")
@click.option("--env", "-e", "env_name", default="default", show_default=True)
@click.option("--yes", "-y", is_flag=True, help="Skip the confirmation prompt.")
def undeploy(app_name, env_name, yes):
    """Delete an app's endpoints.

    This includes the ones `dev` keeps between runs.
    """
    from hips_sonic.apps.manage import undeploy_app
    from hips_sonic.cli import console as ui

    if not yes:
        click.confirm(f"undeploy '{app_name}/{env_name}'?", abort=True)

    events = ui.CleanupEvents()
    try:
        result = asyncio.run(undeploy_app(app_name, env_name, events=events))
    except Exception as exc:  # noqa: BLE001 - surface engine errors cleanly
        raise click.ClickException(str(exc)) from exc
    finally:
        events.close()

    if result.failures:
        for failure in result.failures:
            ui.error(failure)
        raise click.ClickException("undeploy incomplete")
    ui.success(
        f"undeployed [white]{app_name}/{env_name}[/white] "
        f"[dim]{result.endpoints_deleted} endpoints removed[/dim]"
    )


def run() -> None:
    """console-script entry point."""
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if callable(reconfigure):
            reconfigure(errors="replace")
    cli()


if __name__ == "__main__":
    run()
