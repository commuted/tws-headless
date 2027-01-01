#!/usr/bin/env python3
"""
run_engine.py - Start the IB Trading Engine

Full-featured entry point for continuous algorithmic trading with:
- Socket command interface (ibctl.py compatible)
- Plugin execution
- Real-time market data streaming
- Order execution with reconciliation

Usage:
    python3 -m ib.run_engine              # From parent directory
    ./start_trading.sh                     # Via shell script

Options via environment variables:
    PORT=7497 MODE=dry_run python3 -m ib.run_engine

Command line options:
    python3 -m ib.run_engine --port 4002 --mode immediate
    python3 -m ib.run_engine --no-server   # Disable socket server
"""

import argparse
import asyncio
import copy
import logging
import sys
import os
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Optional, List

# Engine log rotation. The file is the operator's record of what the engine did
# overnight, so the cap is generous — 10 files of 10MB. Rotation matters more
# than the exact size: before this the file simply grew forever.
LOG_MAX_BYTES = 10 * 1024 * 1024
LOG_BACKUPS = 10

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S"
)
logger = logging.getLogger("trading")


async def startup_plugin_sequence(pe) -> None:
    """Restore last session's plugins: load them, reconcile, then start them.

    The order is the point, and the engine got both boundaries wrong until
    2026-08-04 by doing reconcile-then-reload in a single pass.

    Reconcile must come AFTER the load. ``reconcile_with_account()`` derives
    what plugins claim from the plugins loaded in memory
    (``PluginExecutive._plugins``), so reconciling first always saw an empty
    claim set — and since reconciliation *sets* ``_unassigned`` to
    (account − claimed) rather than adding to it, that handed ``_unassigned``
    the entire account. The plugins then loaded and claimed the same positions
    on top, leaving every position double-counted until the watchdog's next
    hourly pass corrected it.

    Reconcile must come BEFORE the start, because starting a plugin opens the
    door to trading. ``gld_usd_swap.start()`` self-reconciles its own holding
    flags against portfolio positions and then subscribes to live bars, after
    which a bar can reach its handler and place an MOC order. Both read a
    ledger that should already be squared against the account; otherwise the
    plugin acts on the holdings it persisted at shutdown, which after a STATE
    restore may have come from another machine entirely.

    Reconciliation additionally waits for IB's position snapshot. on_started
    fires before Portfolio.load() has even called reqPositions, so an
    unguarded reconcile compares plugin ledgers against an empty position list
    and deletes every holding as a phantom — observed live on 2026-08-04
    stripping 26 GLD out of gld_usd_swap. An empty ``positions`` means "not
    downloaded yet" just as often as "account holds nothing", so the snapshot
    must be confirmed complete before it can be treated as the truth.

    And when the snapshot never arrives, plugins stay loaded but are NOT
    auto-started. The reconcile-before-start ordering exists because starting
    opens the door to trading; a timeout must not become a side door through
    the same wall. The engine waits generously (five minutes) precisely so
    this path stays rare on unattended restarts.

    Every step runs in a thread so the asyncio event loop stays free for IB
    socket I/O — ``plugin.start()`` may call ``get_historical_data()``, which
    blocks on ``threading.Event.wait()``, and AsyncIBTransport needs the loop
    to deliver those responses.
    """
    pending = []
    positions_ready = True
    try:
        result = await asyncio.to_thread(pe.load_registered_plugins)
        pending = result["pending_start"]
        if result["loaded"]:
            logger.info(f"Loaded plugins from last session: {result['loaded']}")
        if result["failed"]:
            logger.warning(f"Failed to load plugins: {result['failed']}")
    finally:
        # Reconcile even when the load failed or loaded nothing: an empty or
        # partial plugin set still has to be squared against the account, and
        # skipping it would leave _unassigned stale.
        #
        # But never reconcile against a position list that has not arrived.
        # Skipping reconciliation leaves the ledger stale until the watchdog's
        # next pass; reconciling against a phantom-empty account deletes real
        # holdings. Only one of those is recoverable. The wait is generous
        # (five minutes, not the 30s default) because what rides on it is
        # whether plugins get to auto-start at all — see below — and an IB
        # gateway that is merely slow should not cost an unattended restart
        # its strategies.
        portfolio = getattr(pe, "portfolio", None)
        if portfolio is not None and hasattr(portfolio, "wait_for_positions"):
            positions_ready = await portfolio.wait_for_positions(timeout=300.0)

        if not positions_ready:
            logger.error(
                "Skipping startup reconciliation: IB never delivered a complete "
                "position snapshot, and reconciling against an incomplete one "
                "would delete live plugin holdings as phantoms. Plugin ledgers "
                "stay as they were; run 'ibctl reconcile' once positions are up."
            )
        else:
            logger.info("Reconciling plugin holdings with account...")
            report = await asyncio.to_thread(pe.reconcile_with_account)
            if report.get("error"):
                # reconcile_with_account's own positions_ready guard can still
                # refuse (e.g. a disconnect between the wait and the call).
                positions_ready = False
                logger.error(f"Startup reconciliation refused: {report['error']}")
            elif report.get("discrepancies"):
                for line in pe.format_reconciliation_report(report).split("\n"):
                    logger.info(line)
            else:
                logger.info("Reconciliation complete: holdings match account")

    if pending and not positions_ready:
        # Starting a plugin opens the door to trading, and its ledger was
        # never squared against the account this session — the sequence's
        # whole reason for reconciling first. An earlier version started them
        # anyway on this path, which reopened by timeout the exact hazard the
        # reconcile ordering closes: gld_usd_swap subscribes to live bars on
        # start and can place an MOC order against holdings that may be stale
        # or, after a STATE restore, from another machine entirely. Loaded-
        # but-not-started loses at most a session of trading; trading on an
        # unsquared ledger can buy a position the account already holds.
        logger.error(
            f"NOT auto-starting plugins {pending}: their ledgers were never "
            "reconciled this session (no position snapshot). They remain "
            "loaded. Once positions are up, run 'ibctl reconcile', then "
            "'ibctl plugin start <slot>' for each."
        )
    elif pending:
        started = await asyncio.to_thread(pe.start_loaded_plugins, pending)
        if started["started"]:
            logger.info(f"Auto-started plugins: {started['started']}")
        if started["failed"]:
            logger.warning(f"Failed to start plugins: {started['failed']}")


def parse_args():
    """Parse command line arguments"""
    parser = argparse.ArgumentParser(
        description="TWS Headless - Continuous algorithmic trading engine",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Environment variables (override defaults):
  PORT              IB Gateway/TWS port (default: 7497)
  MODE              Order mode: dry_run, immediate, queued (default: dry_run)
  MARKET_DATA_TYPE  IB market data type: 1=live, 3=delayed (default: auto)

Examples:
  python3 -m ib.run_engine
  python3 -m ib.run_engine --port 4002 --mode immediate
  PORT=4002 MODE=immediate python3 -m ib.run_engine
  ./start_trading.sh 4002 immediate
        """,
    )

    # Connection options
    parser.add_argument(
        "--host", default="127.0.0.1",
        help="IB host (default: 127.0.0.1)"
    )
    parser.add_argument(
        "--port", type=int, default=None,
        help="IB port (default: from PORT env or 7497)"
    )
    parser.add_argument(
        "--client-id", type=int, default=1,
        help="Client ID (default: 1)"
    )

    # Order mode
    parser.add_argument(
        "--mode", choices=["dry_run", "immediate", "queued"], default=None,
        help="Order execution mode (default: from MODE env or dry_run)"
    )

    # Paper/live environment separation
    parser.add_argument(
        "--env", choices=["paper", "live"], default=None,
        help="Trading environment (default: auto-detect from port). Namespaces the "
             "command socket, execution DB, and logs so paper and live never comingle."
    )
    parser.add_argument(
        "--allow-env-mismatch", action="store_true",
        help="Override the guardrail that aborts when the connected account's "
             "paper/live nature contradicts --env/port (not recommended)."
    )
    parser.add_argument(
        "--live-confirmed", action="store_true",
        help="Required to run immediate/queued (real) order modes against a LIVE account."
    )
    parser.add_argument(
        "--operator-id", default=os.environ.get("IB_OPERATOR_ID"), metavar="ID",
        help="IB operator ID stamped on every order this system places on its "
             "own (Order.extOperator). IB requires every order message from an "
             "automated system — placements, revisions, cancellations — to "
             "identify the team or individual operating it. Defaults to "
             "$IB_OPERATOR_ID. Never hardcode it: it identifies real people, "
             "like the account id."
    )
    parser.add_argument(
        "--manual-operator-id", default=os.environ.get("IB_MANUAL_OPERATOR_ID"),
        metavar="ID",
        help="Operator ID for orders a person initiates through ibctl (buy, "
             "sell, trade, order, liquidate), as distinct from the automated "
             "id above. Defaults to $IB_MANUAL_OPERATOR_ID."
    )
    parser.add_argument(
        "--account", default=None, metavar="ID",
        help="IB account to trade (e.g. U1234567). Scopes plugin state, holdings, "
             "the execution DB and the account tag on every order. Optional when "
             "the login reports exactly one account; REQUIRED when it reports "
             "several — the engine refuses to guess rather than routing orders by "
             "whichever account IB happened to list first."
    )

    parser.add_argument(
        "--plugin-dir",
        default=None,
        help="Plugin directory path (default: from IB_PLUGIN_DIR env or ./plugins)",
    )

    # STATE snapshot (relocating a stopped platform)
    parser.add_argument(
        "--restore-state", nargs="?", const="", default=None, metavar="PATH",
        help="Restore plugin registry and per-plugin state from a STATE file "
             "before startup reconciliation (default path: ./STATE.json). Off "
             "unless given: without it the engine starts from whatever state is "
             "already on this machine.",
    )
    parser.add_argument(
        "--no-state-on-stop", action="store_true",
        help="Do not write a STATE snapshot when the engine stops (default: write "
             "./STATE.json, which together with a repo image relocates the platform)",
    )

    # Market data type
    parser.add_argument(
        "--market-data-type", type=int, choices=[1, 2, 3, 4], default=None,
        help="IB market data type: 1=live, 2=frozen, 3=delayed, 4=delayed-frozen "
             "(default: auto-detect from account — paper→3, live→1). "
             "Use 1 if your paper account has live data shared from a live account."
    )

    # Command server options
    parser.add_argument(
        "--socket", default=None,
        help="Unix socket path for commands (default: ~/.tws_headless_{env}.sock)"
    )
    parser.add_argument(
        "--no-server", action="store_true",
        help="Disable command server"
    )

    # Logging
    parser.add_argument(
        "--verbose", "-v", action="store_true",
        help="Verbose output"
    )
    parser.add_argument(
        "--quiet", "-q", action="store_true",
        help="Minimal output"
    )

    return parser.parse_args()


def main():
    args = parse_args()

    # Configure logging level
    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)
    elif args.quiet:
        logging.getLogger().setLevel(logging.WARNING)

    # Set plugin directory: CLI arg > env var > default (./plugins relative to project root)
    if args.plugin_dir:
        os.environ["IB_PLUGIN_DIR"] = str(Path(args.plugin_dir).resolve())
    elif not os.environ.get("IB_PLUGIN_DIR"):
        os.environ["IB_PLUGIN_DIR"] = str(Path(__file__).parent.parent / "plugins")

    # Get config from environment, then override with command line
    _port_env = os.environ.get("PORT", "7497")
    try:
        port = args.port or int(_port_env)
    except ValueError:
        logger.error(f"Invalid PORT value '{_port_env}': must be an integer (e.g. PORT=7497)")
        sys.exit(1)

    mode = args.mode or os.environ.get("MODE", "dry_run")

    # Resolve paper/live environment (from --env, else the port). This keys the
    # command socket and log file so paper and live never comingle. Fail loudly
    # rather than guess when neither is conclusive.
    from .environment import resolve_env, socket_path_for, log_path_for
    try:
        env = resolve_env(port, args.env)
    except ValueError as e:
        logger.error(str(e))
        sys.exit(1)

    # Env-keyed command socket (unless the user gave an explicit --socket).
    socket_path = args.socket or socket_path_for(env)

    # Refuse to be the second engine on this environment. Starting one anyway
    # is never useful: both processes default to --client-id 1, IB silently
    # ignores the second connection, and the failure surfaces only as a
    # connection timeout and an abort about a missing managed account. On
    # 2026-08-05 that ran for eight hours — a supervisor restarting the
    # live-order engine every five minutes while a dry_run engine held the
    # client id, and nothing in the logs pointing at why.
    #
    # Running two engines deliberately is still possible: give the second one
    # its own --socket (and --client-id), and this check does not fire.
    from .environment import (
        engine_already_running, EXIT_ALREADY_RUNNING, EXIT_FATAL_CONFIG,
    )
    if not args.no_server and engine_already_running(socket_path):
        logger.error(
            f"An engine is already running on this {env.value} environment "
            f"(command socket {socket_path} is live). Refusing to start a "
            f"second one: both would default to --client-id {args.client_id}, "
            "and IB answers only the first — the second would sit in a "
            "connection-timeout loop without ever trading. Stop the running "
            "engine with './ibctl.py stop', or give this one its own --socket "
            "and --client-id."
        )
        sys.exit(EXIT_ALREADY_RUNNING)

    # The ibapi library logs every request and every raw error payload at INFO
    # (47.8k lines, 13% of a 42MB engine.log on 2026-08-05). All of it is
    # redundant: ib.client re-logs each error at a level that reflects its
    # severity and in a readable form, immediately after. Keep the library at
    # WARNING unless the operator explicitly asked for verbose.
    logging.getLogger("ibapi").setLevel(
        logging.DEBUG if args.verbose else logging.WARNING
    )

    # Env-keyed log file (in addition to console logging from basicConfig).
    #
    # Rotating, because this file had no size bound at all: 42MB and 344k lines
    # reaching back three weeks by 2026-08-05, which is a large part of why an
    # eight-hour outage went unnoticed inside it. LOG_MAX_BYTES * LOG_BACKUPS
    # caps the set; with the INFO floods above removed that is a long history,
    # not a small one.
    log_file = log_path_for(env)
    try:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        _file_handler = RotatingFileHandler(
            log_file, maxBytes=LOG_MAX_BYTES, backupCount=LOG_BACKUPS,
        )
        _file_handler.setFormatter(
            logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")
        )
        logging.getLogger().addHandler(_file_handler)
    except OSError as e:
        logger.warning(f"Could not open log file {log_file}: {e}")

    mdt_env = os.environ.get("MARKET_DATA_TYPE")
    if mdt_env is not None:
        try:
            _mdt_int = int(mdt_env)
        except ValueError:
            logger.error(
                f"Invalid MARKET_DATA_TYPE value '{mdt_env}': "
                "must be 1 (live), 2 (frozen), 3 (delayed), or 4 (delayed-frozen)"
            )
            sys.exit(1)
    else:
        _mdt_int = None
    market_data_type = args.market_data_type or _mdt_int

    logger.info("=" * 60)
    logger.info("IB Trading Engine")
    logger.info("=" * 60)
    logger.info(f"Environment: {env.value.upper()}")
    logger.info(f"Port: {port}")
    logger.info(f"Order Mode: {mode}")
    logger.info(f"Market Data Type: {market_data_type if market_data_type else 'auto'}")
    logger.info(f"Socket: {socket_path if not args.no_server else 'disabled'}")
    logger.info(f"Log file: {log_file}")
    logger.info("Engine Mode: Plugin Executive")
    logger.info("=" * 60)

    # Import components
    from .trading_engine import TradingEngine, EngineConfig
    from .plugin_executive import OrderExecutionMode
    from .data_feed import DataType
    from .command_server import CommandServer

    # Map mode string to enum
    mode_map = {
        "dry_run": OrderExecutionMode.DRY_RUN,
        "immediate": OrderExecutionMode.IMMEDIATE,
        "queued": OrderExecutionMode.QUEUED,
    }

    valid_modes = list(mode_map)
    if mode not in mode_map:
        logger.error(
            f"Invalid MODE '{mode}'. Valid values: {', '.join(valid_modes)}. "
            "Set MODE env var or use --mode flag."
        )
        sys.exit(1)

    # Create engine config
    config = EngineConfig(
        host=args.host,
        port=port,
        client_id=args.client_id,
        order_mode=mode_map[mode],
        enable_message_bus=True,
        market_data_type=market_data_type,
    )

    # Create engine
    logger.info("Creating engine...")
    engine = TradingEngine(config)

    # Create command handler and server
    command_server: Optional[CommandServer] = None
    if not args.no_server:
        command_server = CommandServer(socket_path=socket_path)
        handler = EngineCommandHandler(engine)
        handler.register_commands(command_server)

    # Load orders system plugin for socket order execution
    try:
        from plugins.orders import OrdersPlugin
        from .plugin_executive import ExecutionMode

        orders_plugin = OrdersPlugin(
            portfolio=engine.portfolio,
            message_bus=engine.message_bus,
        )
        if engine.plugin_executive:
            engine.plugin_executive.register_plugin(
                orders_plugin,
                execution_mode=ExecutionMode.MANUAL,
                enabled=True,
            )
            logger.info(f"Added system plugin: {orders_plugin.name}")
    except ImportError as e:
        logger.warning(f"Could not load orders plugin: {e}")

    # Load example plugin
    try:
        from plugins.momentum_5day import create_default_momentum_5day

        plugin = create_default_momentum_5day()
        if engine.plugin_executive:
            engine.plugin_executive.register_plugin(plugin, enabled=True)
            logger.info(f"Added plugin: {plugin.name}")
    except ImportError as e:
        logger.warning(f"Could not load example plugin: {e}")

    # Load paper test feeds plugin
    try:
        from plugins.paper_tests.paper_test_feeds import PaperTestFeedsPlugin
        from .plugin_executive import ExecutionMode

        paper_test_feeds = PaperTestFeedsPlugin(
            portfolio=engine.portfolio,
            message_bus=engine.message_bus,
        )
        if engine.plugin_executive:
            engine.plugin_executive.register_plugin(
                paper_test_feeds,
                execution_mode=ExecutionMode.MANUAL,
                enabled=True,
            )
            logger.info(f"Added plugin: {paper_test_feeds.name}")
    except ImportError as e:
        logger.warning(f"Could not load paper_test_feeds plugin: {e}")

    # Load and start the watchdog plugin (anomaly detection + alert sink).
    # Started immediately — a watchdog that must be switched on manually is
    # a watchdog that's off. Its checks no-op safely until IB connects.
    try:
        from plugins.watchdog import WatchdogPlugin
        from .plugin_executive import ExecutionMode

        watchdog = WatchdogPlugin(
            portfolio=engine.portfolio,
            message_bus=engine.message_bus,
        )
        if engine.plugin_executive:
            engine.plugin_executive.register_plugin(
                watchdog,
                execution_mode=ExecutionMode.MANUAL,
                enabled=True,
            )
            if engine.plugin_executive.start_plugin(watchdog.name):
                logger.info(f"Added and started plugin: {watchdog.name}")
            else:
                logger.warning("Watchdog plugin registered but failed to start")
    except ImportError as e:
        logger.warning(f"Could not load watchdog plugin: {e}")

    # Callbacks
    # Populated by on_started if a paper/live guardrail trips; checked in _run()
    # to hard-fail before any reconciliation or trading occurs.
    abort = {"reason": None, "fatal": False}

    def on_started():
        logger.info("Engine started successfully")

        # Configure per-account state before reconciliation and auto-reload.
        # Without a known account we cannot scope state, execution logging, or
        # the paper/live guardrail — so refuse to start rather than silently fall
        # back to shared/default files (which would comingle paper and live).
        if not (engine.portfolio and engine.portfolio.managed_accounts):
            abort["reason"] = (
                "No managed account reported by IB (waited "
                f"{engine.config.managed_accounts_timeout:.0f}s after connect). "
                "Refusing to start on shared/default state without a known "
                "account — paper/live separation and the environment guardrail "
                "cannot be enforced. If this repeats rather than clearing on "
                f"its own, suspect --client-id {args.client_id}: IB answers "
                "only the first connection to use an id and never replies to "
                "the second, which looks exactly like this. Check for another "
                "engine or API client on this gateway. Transient causes that "
                "do clear: TWS/Gateway just logged in or mid-restart, or 2FA "
                "pending. The supervisor will retry with backoff."
            )
            logger.error(abort["reason"])
            return

        # Which account this engine trades. Named explicitly with --account, or
        # inferred only when the login reports exactly one. A login reporting
        # several is refused rather than resolved positionally — see
        # environment.resolve_account.
        from .environment import resolve_account
        account_id, acct_err = resolve_account(
            args.account, engine.portfolio.managed_accounts
        )
        if acct_err:
            abort["reason"] = acct_err
            abort["fatal"] = True
            logger.error(acct_err)
            return
        logger.info(
            f"Active account: {account_id}"
            f"{' (from --account)' if args.account else ''}"
            f" [login reports: {engine.portfolio.managed_accounts}]"
        )

        # Guardrail: refuse to proceed if the connected account's paper/live
        # nature contradicts the declared environment, or if real orders would
        # run against a live account without confirmation. Runs BEFORE any
        # state config, reconciliation, or plugin auto-reload.
        from .environment import check_env_consistency, require_live_confirmation
        err = check_env_consistency(env, account_id, args.allow_env_mismatch)
        if err is None:
            err = require_live_confirmation(env, mode_map[mode], args.live_confirmed)
        if err:
            # A guardrail refusal is a misconfiguration, not a transient fault:
            # the wrong --env, or immediate/queued against a live account with
            # no --live-confirmed. Retrying cannot fix either, and retrying
            # quietly is how a supervisor sat relaunching a non-trading engine
            # for eight hours on 2026-08-05. Mark it fatal so the supervisor
            # stops and the operator sees one loud failure.
            abort["reason"] = err
            abort["fatal"] = True
            logger.error(err)
            return

        from .plugin_store import configure_plugin_store
        from .execution_db import configure_execution_db
        configure_plugin_store(account_id)
        configure_execution_db(account_id)
        # Route every order to the resolved account rather than letting
        # placeOrder fall back to whichever one IB listed first.
        engine.portfolio.trading_account = account_id

        # Operator identity. Stamped on every order message; see
        # Portfolio.operator_id. Not fatal when absent — refusing to trade
        # would be a new way for a misconfiguration to halt a working system —
        # but loud, because an order message missing it is non-compliant and
        # IB may reject it outright.
        engine.portfolio.operator_id = args.operator_id
        engine.portfolio.manual_operator_id = args.manual_operator_id
        if args.operator_id:
            logger.info(
                f"Operator ID: automated={args.operator_id}, "
                f"manual={args.manual_operator_id or 'UNSET'}")
        else:
            logger.critical(
                "No operator ID configured (--operator-id / $IB_OPERATOR_ID). "
                "IB requires every order message from an automated system to "
                "carry one; orders will be sent without it and may be rejected."
            )
        if not args.manual_operator_id:
            logger.warning(
                "No manual operator ID (--manual-operator-id / "
                "$IB_MANUAL_OPERATOR_ID) — orders placed through ibctl will "
                "carry the automated id instead of identifying the person.")
        if engine.plugin_executive:
            engine.plugin_executive.set_account(account_id)

        # Restore a STATE snapshot before reconciliation and auto-reload, so the
        # engine reloads the plugin set the snapshot describes and reconciliation
        # then settles it against live IB positions. Opt-in via --restore-state.
        if args.restore_state is not None:
            from . import state_file as state_mod
            state_path = Path(args.restore_state) if args.restore_state else state_mod.default_state_path()
            try:
                snapshot = state_mod.load_state(state_path)
                report = state_mod.restore_state(
                    snapshot,
                    plugin_dir=Path(os.environ["IB_PLUGIN_DIR"]),
                    expected_account=account_id,
                )
                for line in state_mod.format_restore_report(report).split("\n"):
                    logger.info(line)
            except Exception as e:
                # A restore that half-applied is worse than one that did not run:
                # the operator asked to start from a specific state and must not
                # be left guessing which one the engine actually has.
                abort["reason"] = f"STATE restore from {state_path} failed: {e}"
                logger.error(abort["reason"])
                return

        if command_server:
            if command_server.start():
                logger.info(f"Command server listening on {socket_path}")
            else:
                logger.warning("Failed to start command server")

        if engine.plugin_executive:
            _reload_task = asyncio.get_event_loop().create_task(
                startup_plugin_sequence(engine.plugin_executive)
            )

            def _on_reload_done(t):
                if not t.cancelled() and t.exception():
                    logger.error(f"Plugin startup sequence failed: {t.exception()}")

            _reload_task.add_done_callback(_on_reload_done)

        logger.info("Streaming data - press Ctrl+C 3x to stop")

    def on_stopped():
        logger.info("Engine stopped")

        # Write the STATE snapshot before tearing down the command server. This
        # runs after PluginExecutive.stop() has flushed every plugin's state.json,
        # so the snapshot reads the freshly-saved files rather than stale ones.
        if not args.no_state_on_stop:
            accounts = getattr(engine.portfolio, "managed_accounts", None) if engine.portfolio else None
            if accounts:
                try:
                    from . import state_file as state_mod
                    snapshot = state_mod.collect_state(
                        accounts[0],
                        plugin_dir=Path(os.environ["IB_PLUGIN_DIR"]),
                    )
                    path = state_mod.write_state(snapshot)
                    logger.info(f"STATE snapshot written to {path}")
                except Exception as e:
                    # Never let snapshot failure block shutdown.
                    logger.error(f"Failed to write STATE snapshot: {e}")
            else:
                logger.warning("No managed account known; skipping STATE snapshot")

        if command_server:
            command_server.stop()

    def on_signal(name, signal):
        logger.info(f"SIGNAL [{name}]: {signal.action} {signal.quantity} {signal.symbol} - {signal.reason}")

    def on_bar(symbol, bar, data_type):
        if data_type == DataType.BAR_1MIN:
            logger.debug(f"[{symbol}] O={bar.open:.2f} H={bar.high:.2f} L={bar.low:.2f} C={bar.close:.2f} V={bar.volume}")

    def on_error(err):
        logger.error(f"Engine error: {err}")

    engine.on_started = on_started
    engine.on_stopped = on_stopped
    engine.on_signal = on_signal
    engine.on_bar = on_bar
    engine.on_error = on_error

    # Start engine
    logger.info("Connecting to IB...")

    async def _run():
        if await engine.start():
            if abort["reason"]:
                logger.error(f"Aborting startup: {abort['reason']}")
                await engine.stop()
                await engine.wait_until_stopped()
                return EXIT_FATAL_CONFIG if abort["fatal"] else 1
            await engine.run_forever()
            # run_forever() returns as soon as _shutdown_event is set, and
            # stop() sets that at its start — so a stop triggered by Ctrl+C or
            # `ibctl stop` is still running right now. Returning here would end
            # asyncio.run() and tear the process down mid-shutdown, losing the
            # plugin-state flush in PluginExecutive.stop() and the STATE
            # snapshot written from on_stopped. Both were observed missing on
            # 2026-08-04 before this wait existed.
            await engine.stop()              # no-op if one is already in flight
            await engine.wait_until_stopped()  # ...so wait for that one too
            logger.info("Engine stopped.")
            return 0
        else:
            logger.error("Failed to start engine")
            return 1

    return asyncio.run(_run())


_STATE_DISPLAY = {"started": "running", "loaded": "idle"}


def _smart_routed(contract):
    """A copy of a position's contract that IB will route via SMART.

    Contracts from reqPositions carry the listing venue in `exchange`
    (GLD/SPY come back as ARCA). Ordering on one as-is is a direct-routed
    order; with the Gateway's direct-routing precaution on, IB answers 10311
    and discards it (error 201). Seen on paper 2026-12-30 with `ibctl order
    buy SPY 1`, and the same would hit `sell` and the emergency liquidation.
    Stocks and ETFs go via SMART with the listing kept as primaryExchange;
    other security types are left alone."""
    if contract is None or getattr(contract, "secType", "") != "STK":
        return contract
    exchange = getattr(contract, "exchange", "") or ""
    if exchange == "SMART":
        return contract
    routed = copy.copy(contract)
    if exchange and not getattr(routed, "primaryExchange", ""):
        routed.primaryExchange = exchange
    routed.exchange = "SMART"
    return routed


def _display_state(raw: str) -> str:
    return _STATE_DISPLAY.get(raw, raw)


def _iso_bar_date(raw) -> str:
    """An IB bar date as ISO-8601 UTC, whatever form it arrived in.

    Imported lazily: run_engine is also the CLI entry point, and bar_store
    pulls in sqlite machinery that a --help run has no reason to load.
    """
    from ib.bar_store import parse_ib_bar_dt
    try:
        return parse_ib_bar_dt(str(raw)).isoformat()
    except (ValueError, TypeError, AttributeError):
        return str(raw)


def _format_uptime(seconds: float) -> str:
    # Compact d/h/m/s uptime — same shape ps(1)'s ELAPSED uses so it lines up
    # with what an operator would see from ps -o etime. Only prints the leading
    # non-zero units, so a fresh engine reads "12s", not "0d 0h 0m 12s".
    seconds = int(max(0, seconds))
    days, rem = divmod(seconds, 86400)
    hours, rem = divmod(rem, 3600)
    mins, secs = divmod(rem, 60)
    if days:
        return f"{days}d {hours}h {mins}m"
    if hours:
        return f"{hours}h {mins}m"
    if mins:
        return f"{mins}m {secs}s"
    return f"{secs}s"


class EngineCommandHandler:
    """
    Command handler for the trading engine.

    Provides socket commands for controlling the engine via ibctl.py.
    """

    def __init__(self, engine):
        import threading
        self.engine = engine
        self._liquidation_in_progress = False
        self._liquidation_lock = threading.Lock()

    def register_commands(self, server: 'CommandServer'):
        """Register all command handlers with the server"""
        from .command_server import CommandServer

        server.register_handler("status", self.handle_status)
        server.register_handler("positions", self.handle_positions)
        server.register_handler("summary", self.handle_summary)
        server.register_handler("account", self.handle_account)
        server.register_handler("commissions", self.handle_commissions)
        server.register_handler("costs", self.handle_costs)
        server.register_handler("liquidate", self.handle_liquidate)
        server.register_handler("stop", self.handle_stop)
        server.register_handler("shutdown", self.handle_stop)
        server.register_handler("sell", self.handle_sell)
        server.register_handler("buy", self.handle_buy)
        server.register_handler("trade", self.handle_trade)
        server.register_handler("pause", self.handle_pause)
        server.register_handler("resume", self.handle_resume)
        server.register_handler("order", self.handle_order)
        server.register_handler("transfer", self.handle_transfer)
        server.register_handler("reconcile", self.handle_reconcile)
        server.register_handler("historical", self.handle_historical)

        server.register_handler("plugin", self.handle_plugin)
        server.register_handler("activity", self.handle_activity)

    def handle_activity(self, args: List[str]):
        """Handle 'activity' — day-anchored account activity summary.

        Args:
            args: optional [DAYS] — look back this many ET calendar days
                  for executions (default 1 = today ET). Non-integer ignored.
        """
        from .command_server import CommandResult, CommandStatus
        from datetime import datetime as _dt, timedelta as _td, timezone as _tz
        try:
            from zoneinfo import ZoneInfo
            _ET = ZoneInfo("America/New_York")
        except Exception:
            _ET = None

        try:
            days_back = 1
            if args:
                try:
                    days_back = max(1, int(args[0]))
                except (TypeError, ValueError):
                    pass

            # Filter window: midnight ET on (today - days_back + 1) → now.
            # ExecutionDatabase stores naive UTC ISO strings, so convert
            # the midnight-ET boundary to UTC and strip tzinfo for the
            # string comparison to be meaningful (this was the tz bug in
            # the previous cut — .astimezone(None) returned system local,
            # not UTC).
            if _ET is not None:
                now_utc = _dt.now(_tz.utc)
                now_et = now_utc.astimezone(_ET)
                start_et = (now_et - _td(days=days_back - 1)).replace(
                    hour=0, minute=0, second=0, microsecond=0
                )
                start_utc = start_et.astimezone(_tz.utc).replace(tzinfo=None)
            else:
                # No zoneinfo (shouldn't happen on Python 3.9+): fall back
                # to system local. Fires a hedge message noting the drift.
                start_utc = (_dt.now() - _td(days=days_back - 1)).replace(
                    hour=0, minute=0, second=0, microsecond=0
                )

            # --- completed executions ---
            from .execution_db import get_execution_db
            db = get_execution_db()
            execs = db.get_all_executions(start_date=start_utc)
            completed = []
            for e in execs:
                comm = db.get_commission_for_execution(e.exec_id)
                completed.append({
                    "timestamp":    e.timestamp.isoformat(),
                    "side":         e.side,
                    "symbol":       e.symbol,
                    "quantity":     e.shares,
                    "price":        e.avg_price,
                    "commission":   comm.commission if comm else None,
                    "realized_pnl": comm.realized_pnl if comm else None,
                    "order_id":     e.order_id,
                    "exec_id":      e.exec_id,
                })

            # --- pending / working orders ---
            pending = []
            portfolio = self.engine.portfolio
            if portfolio:
                for o in portfolio.pending_orders:
                    pending.append({
                        "order_id":     o.order_id,
                        "symbol":       o.symbol,
                        "action":       o.action,
                        "quantity":     o.quantity,
                        "order_type":   o.order_type,
                        "status":       o.status.value if hasattr(o.status, "value") else str(o.status),
                        "submitted_at": o.submitted_time,
                    })

            # --- day-anchored NAV / P&L ---
            engine_status = self.engine.get_status()
            day_open_nav = self.engine.get_day_open_nav()
            current_nav = None
            summary = portfolio.get_account_summary() if portfolio else None
            if summary and summary.net_liquidation > 0:
                current_nav = summary.net_liquidation
            day_pnl = None
            if day_open_nav is not None and current_nav is not None:
                day_pnl = current_nav - day_open_nav

            # --- realized P&L in the reported window (sum of commissions) ---
            realized = sum(t["realized_pnl"] or 0.0 for t in completed)
            total_commission = sum(t["commission"] or 0.0 for t in completed)

            data = {
                "session_started_at": engine_status.get("started_at"),
                "uptime_seconds":     engine_status.get("uptime_seconds"),
                "account_id":         summary.account_id if summary else None,
                "day_open_nav":       day_open_nav,
                "current_nav":        current_nav,
                "day_pnl":            day_pnl,
                "window": {
                    "days_back": days_back,
                    "start":     start_utc.isoformat() if hasattr(start_utc, "isoformat") else str(start_utc),
                    "realized_pnl":     realized,
                    "total_commission": total_commission,
                },
                "completed_trades": completed,
                "pending_orders":   pending,
            }
            message = (
                f"Activity: {len(completed)} completed, {len(pending)} pending"
                + (f" | day P&L ${day_pnl:+,.2f}" if day_pnl is not None else "")
                + (f" | realized ${realized:+,.2f}" if completed else "")
            )
            return CommandResult(
                status=CommandStatus.SUCCESS,
                message=message,
                data=data,
            )
        except Exception as e:
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Failed to get activity: {e}",
            )

    def handle_status(self, args: List[str]):
        """Handle 'status' command"""
        from .command_server import CommandResult, CommandStatus

        try:
            status = self.engine.get_status()
            portfolio = self.engine.portfolio

            message = (
                f"Engine: {status['state']} | "
                f"Connected: {status['connected']} | "
                f"Positions: {status['portfolio']['positions'] if status['portfolio'] else 0} | "
                f"Uptime: {_format_uptime(status.get('uptime_seconds', 0))}"
            )

            return CommandResult(
                status=CommandStatus.SUCCESS,
                message=message,
                data=status,
            )
        except Exception as e:
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Failed to get status: {e}",
            )

    def handle_positions(self, args: List[str]):
        """Handle 'positions' command"""
        from .command_server import CommandResult, CommandStatus

        try:
            positions = self.engine.portfolio.positions
            pos_data = []
            for pos in sorted(positions, key=lambda p: p.market_value, reverse=True):
                pos_data.append({
                    "symbol": pos.symbol,
                    "quantity": pos.quantity,
                    "price": pos.current_price,
                    "value": pos.market_value,
                    "pnl": pos.unrealized_pnl,
                    "allocation": pos.allocation_pct,
                })

            return CommandResult(
                status=CommandStatus.SUCCESS,
                message=f"{len(positions)} positions",
                data={"positions": pos_data},
            )
        except Exception as e:
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Failed to get positions: {e}",
            )

    def handle_account(self, args: List[str]):
        """Handle 'account' command - request FRESH account data from IB.

        Distinct from 'summary', which is plugin-oriented: this reports what IB
        says about the account itself, including every raw tag it sent, with no
        plugin ledger interpretation layered on top. When a plugin's view and
        the account disagree, this is the side that is authoritative.

        This command requests fresh data from IB via reqAccountSummary(), not
        cached data from portfolio load.
        """
        import threading
        from .command_server import CommandResult, CommandStatus
        from ibapi.account_summary_tags import AccountSummaryTags

        try:
            portfolio = self.engine.portfolio
            if not portfolio or not portfolio.connected:
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message="Not connected to IB",
                )

            # Request fresh account summary from IB
            done = threading.Event()
            fresh_account = {}

            def on_summary(req_id: int, account: str, tag: str, value: str, currency: str):
                """Callback for each account summary tag"""
                if account not in fresh_account:
                    fresh_account[account] = {"values": {}}
                fresh_account[account]["values"][tag] = {"value": value, "currency": currency}
                
                # Parse key values
                try:
                    if tag == "NetLiquidation":
                        fresh_account[account]["net_liquidation"] = float(value)
                    elif tag == "TotalCashValue":
                        fresh_account[account]["total_cash"] = float(value)
                    elif tag == "BuyingPower":
                        fresh_account[account]["buying_power"] = float(value)
                    elif tag == "AvailableFunds":
                        fresh_account[account]["available_funds"] = float(value)
                    elif tag == "Currency":
                        fresh_account[account]["currency"] = value
                except ValueError:
                    pass

            def on_end():
                """Callback when account summary is complete"""
                done.set()

            # Register temporary callbacks
            old_summary_cb = portfolio._callbacks.get("accountSummary")
            old_end_cb = portfolio._callbacks.get("accountSummaryEnd")
            portfolio._callbacks["accountSummary"] = on_summary
            portfolio._callbacks["accountSummaryEnd"] = on_end

            try:
                # Request account summary from IB
                req_id = portfolio.get_next_req_id()
                portfolio.reqAccountSummary(req_id, "All", AccountSummaryTags.AllTags)

                # Wait for completion (30 second timeout)
                if not done.wait(30.0):
                    portfolio.cancelAccountSummary(req_id)
                    return CommandResult(
                        status=CommandStatus.ERROR,
                        message="Timeout waiting for account summary from IB (30s)",
                    )

                portfolio.cancelAccountSummary(req_id)

            finally:
                # Restore original callbacks
                if old_summary_cb:
                    portfolio._callbacks["accountSummary"] = old_summary_cb
                else:
                    portfolio._callbacks.pop("accountSummary", None)
                if old_end_cb:
                    portfolio._callbacks["accountSummaryEnd"] = old_end_cb
                else:
                    portfolio._callbacks.pop("accountSummaryEnd", None)

            # Extract first account (usually only one)
            if not fresh_account:
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message="No account data received from IB",
                )

            account_id = list(fresh_account.keys())[0]
            account_data = fresh_account[account_id]

            data = {
                "account_id": account_id,
                "currency": account_data.get("currency", "USD"),
                "net_liquidation": account_data.get("net_liquidation", 0.0),
                "total_cash": account_data.get("total_cash", 0.0),
                "buying_power": account_data.get("buying_power", 0.0),
                "available_funds": account_data.get("available_funds", 0.0),
                "is_valid": account_data.get("net_liquidation", 0.0) > 0,
                "values": account_data.get("values", {}),
            }

            lines = [
                "=" * 50,
                "ACCOUNT (FRESH FROM IB)",
                "=" * 50,
                f"Account:          {account_id}",
                f"Currency:         {data['currency']}",
                f"Net Liquidation:  ${data['net_liquidation']:,.2f}",
                f"Total Cash:       ${data['total_cash']:,.2f}",
                f"Available Funds:  ${data['available_funds']:,.2f}",
                f"Buying Power:     ${data['buying_power']:,.2f}",
            ]
            if not data["is_valid"]:
                lines.append(
                    "  WARNING: net liquidation is zero — IB has not sent a "
                    "usable account summary yet; these numbers are not real."
                )
            if data["values"]:
                lines.append("")
                lines.append(f"ALL IB TAGS ({len(data['values'])}):")
                lines.append("-" * 50)
                for tag in sorted(data["values"]):
                    val_info = data["values"][tag]
                    lines.append(f"  {tag:<28} {val_info['value']}")
            lines.append("=" * 50)
            message = "\n".join(lines)

            return CommandResult(
                status=CommandStatus.SUCCESS, message=message, data=data,
            )
        except Exception as e:
            import traceback
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Failed to get account summary: {e}\n{traceback.format_exc()}",
            )

    def handle_costs(self, args: List[str]):
        """Handle 'costs' - trading cost broken into commission and slippage.

        Usage:
            costs [--symbol SYM] [--days N]

        Reads the local execution database only; unlike `commissions` it does
        not round-trip to IB, because everything it reports was recorded at
        fill time. Commission is normalised to bp of notional so it can be
        compared against an edge, and slippage is measured against the price
        the strategy decided at. Orders placed before decision_price was
        recorded report slippage as unknown rather than zero.
        """
        from .command_server import CommandResult, CommandStatus
        from .execution_db import get_execution_db
        from datetime import datetime, timedelta

        symbol, days = None, 30
        i = 0
        while i < len(args):
            if args[i] == "--symbol" and i + 1 < len(args):
                symbol = args[i + 1].upper(); i += 2
            elif args[i] == "--days" and i + 1 < len(args):
                try:
                    days = max(1, int(args[i + 1]))
                except ValueError:
                    return CommandResult(status=CommandStatus.ERROR,
                                         message=f"Invalid --days: {args[i+1]}")
                i += 2
            else:
                i += 1
        try:
            report = get_execution_db().get_cost_report(
                symbol=symbol, start_date=datetime.now() - timedelta(days=days))
            report["days"] = days
            t = report["totals"]
            bar = "=" * 86

            def bp(v, w=9):
                return f"{v:>{w}.2f}" if v is not None else f"{'n/a':>{w}}"

            lines = [bar, f"TRADING COST over the last {days}d"
                     + (f"  [{symbol}]" if symbol else ""), bar]
            if not report["orders"]:
                lines += ["", "  No executions in this window."]
            else:
                lines.append(
                    f"  {'when':<17}{'ord':>4}{'sym':>6}{'side':>5}{'qty':>7}"
                    f"{'fill':>10}{'decided':>10}{'slip bp':>9}{'comm bp':>9}{'cost bp':>9}")
                lines.append("-" * 86)
                for o in report["orders"]:
                    dp = (f"{o['decision_price']:.4f}"
                          if o["decision_price"] else "n/a")
                    lines.append(
                        f"  {o['timestamp'][:16]:<17}{o['order_id']:>4}"
                        f"{o['symbol']:>6}{o['side']:>5}{o['shares']:>7.0f}"
                        f"{o['avg_price']:>10.4f}{dp:>10}"
                        f"{bp(o['slippage_bp'])}{bp(o['commission_bp'])}"
                        f"{bp(o['total_cost_bp'])}")
                lines += ["-" * 86,
                          f"  {report['totals']['order_count']} orders, "
                          f"notional ${t['notional']:,.0f}",
                          f"  commission ${t['commission']:,.2f} = "
                          f"{bp(t['commission_bp'], 0)} bp",
                          f"  slippage   {bp(t['slippage_bp'], 0)} bp "
                          f"(notional-weighted, {t['slippage_coverage']*100:.0f}% of "
                          f"notional has a recorded decision price)",
                          f"  TOTAL      {bp(t['total_cost_bp'], 0)} bp"]
                if report["round_trips"]:
                    lines += ["", "ROUND TRIPS:", "-" * 86,
                              f"  {'sym':<6}{'qty':>7}{'buy':>11}{'sell':>11}"
                              f"{'gross':>12}{'comm':>9}{'net':>12}"]
                    for r in report["round_trips"]:
                        lines.append(
                            f"  {r['symbol']:<6}{r['qty']:>7.0f}"
                            f"{r['buy_price']:>11.4f}{r['sell_price']:>11.4f}"
                            f"{r['gross_pnl']:>12,.2f}{r['commission']:>9,.2f}"
                            f"{r['net_pnl']:>12,.2f}")
            lines.append(bar)
            return CommandResult(
                status=CommandStatus.SUCCESS,
                message="\n".join(lines),
                data=report,
            )
        except Exception as e:
            logger.error(f"costs command failed: {e}")
            return CommandResult(status=CommandStatus.ERROR,
                                 message=f"Cost report failed: {e}")

    def handle_commissions(self, args: List[str]):
        """Handle 'commissions' command - request FRESH commission data from IB.

        Usage:
            commissions [--symbol SYM] [--days N]

        This command requests fresh execution and commission data from IB via
        reqExecutions(), not just cached data from the local database.
        """
        import threading
        from .command_server import CommandResult, CommandStatus
        from .execution_db import get_execution_db
        from datetime import datetime, timedelta

        try:
            portfolio = self.engine.portfolio
            if not portfolio or not portfolio.connected:
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message="Not connected to IB",
                )

            symbol = None
            days = None
            i = 0
            while i < len(args):
                if args[i] == "--symbol" and i + 1 < len(args):
                    symbol = args[i + 1].upper(); i += 2
                elif args[i] == "--days" and i + 1 < len(args):
                    try:
                        days = int(args[i + 1])
                    except ValueError:
                        return CommandResult(
                            status=CommandStatus.ERROR,
                            message=f"--days expects a number, got {args[i + 1]!r}",
                        )
                    i += 2
                else:
                    i += 1

            # Request fresh executions from IB
            done = threading.Event()
            
            def on_exec_end(req_id: int):
                """Callback when execution download is complete"""
                done.set()

            # Register temporary callback
            old_exec_end_cb = portfolio._callbacks.get("execDetailsEnd")
            portfolio._callbacks["execDetailsEnd"] = on_exec_end

            try:
                from ibapi.execution import ExecutionFilter
                
                # Request executions from IB
                req_id = portfolio.get_next_req_id()
                exec_filter = ExecutionFilter()
                # Empty filter gets all executions for today
                
                portfolio._executions_done.clear()
                portfolio.reqExecutions(req_id, exec_filter)

                # Wait for completion (30 second timeout)
                if not done.wait(30.0):
                    return CommandResult(
                        status=CommandStatus.ERROR,
                        message="Timeout waiting for executions from IB (30s)",
                    )

            finally:
                # Restore original callback
                if old_exec_end_cb:
                    portfolio._callbacks["execDetailsEnd"] = old_exec_end_cb
                else:
                    portfolio._callbacks.pop("execDetailsEnd", None)

            # Now query the database for commission report
            start_date = datetime.now() - timedelta(days=days) if days else None
            report = get_execution_db().get_commission_report(
                symbol=symbol, start_date=start_date,
            )

            cur = report.get("currency") or ""
            scope = f" for {symbol}" if symbol else ""
            window = f" over the last {days}d" if days else ""
            lines = [
                "=" * 50,
                f"COMMISSIONS AND FEES{scope}{window}",
                "=" * 50,
                f"Total commission:  ${report['total_commission']:,.2f} {cur}",
                f"Realized P&L:      ${report['total_realized_pnl']:,.2f}",
                f"Records:           {report['record_count']}",
            ]
            if report["record_count"] == 0:
                lines.append("")
                lines.append(
                    "  No commission records. IB reports commissions "
                    "separately from fills, so this stays empty until "
                    "something actually executes."
                )
            elif report["by_symbol"]:
                lines.append("")
                lines.append("BY SYMBOL:")
                lines.append("-" * 50)
                lines.append(f"  {'Symbol':<10} {'Commission':>12} {'Realized':>12} {'N':>5}")
                for row in report["by_symbol"]:
                    # A commission whose execution is missing has no symbol;
                    # it is still real money, so it is shown, not dropped.
                    name = row["symbol"] or "(unattributed)"
                    lines.append(
                        f"  {name:<10} {row['commission']:>12,.2f} "
                        f"{row['realized_pnl']:>12,.2f} {row['count']:>5}"
                    )
            lines.append("=" * 50)
            message = "\n".join(lines)

            return CommandResult(
                status=CommandStatus.SUCCESS, message=message, data=report,
            )
        except Exception as e:
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Failed to build commission report: {e}",
            )

    def handle_summary(self, args: List[str]):
        """Handle 'summary' command - account summary with plugin breakdown"""
        from .command_server import CommandResult, CommandStatus

        try:
            portfolio = self.engine.portfolio

            account = portfolio.get_account_summary()
            total_value = portfolio.total_value
            total_pnl = portfolio.total_pnl
            positions = portfolio.positions

            # Get cash from account or plugin executive
            cash_balance = 0.0
            if account and account.is_valid:
                cash_balance = getattr(account, "cash", None)
                if not isinstance(cash_balance, (int, float)):
                    cash_balance = account.available_funds or 0.0

            account_data = {
                "total_value": total_value,
                "cash": cash_balance,
                "positions_value": total_value - cash_balance,
                "total_pnl": total_pnl,
            }
            if account and account.is_valid:
                account_data.update({
                    "account_id": account.account_id,
                    "net_liquidation": account.net_liquidation,
                    "available_funds": account.available_funds,
                    "buying_power": account.buying_power,
                })

            # Get plugin holdings breakdown if using plugin executive
            plugin_holdings = {}
            unassigned = None
            if self.engine.plugin_executive:
                # Sync unassigned holdings with current portfolio state FIRST
                self.engine.plugin_executive.sync_unassigned_holdings()

                # Then get holdings summary (now includes synced unassigned data)
                holdings_summary = self.engine.plugin_executive.get_holdings_summary()
                plugin_holdings = holdings_summary.get("plugins", {})
                unassigned = holdings_summary.get("unassigned")

            data = {
                "account": account_data,
                "portfolio": {
                    "total_value": total_value,
                    "cash": cash_balance,
                    "total_pnl": total_pnl,
                    "position_count": len(positions),
                },
                "plugins": plugin_holdings,
                "unassigned": unassigned,
            }

            lines = [
                "=" * 50,
                "ACCOUNT SUMMARY",
                "=" * 50,
                f"Total Value:    ${total_value:>12,.2f}",
                f"Cash:           ${cash_balance:>12,.2f}",
                f"Positions Value: ${total_value - cash_balance:>11,.2f}",
                f"Total P&L:      ${total_pnl:>12,.2f}",
                f"Positions:      {len(positions):>12}",
            ]
            if account_data.get("buying_power"):
                lines.append(f"Buying Power:   ${account_data.get('buying_power', 0):>12,.2f}")

            # Show plugin breakdown if available
            if plugin_holdings:
                lines.append("")
                lines.append("PLUGIN HOLDINGS:")
                lines.append("-" * 50)
                for name, info in plugin_holdings.items():
                    plugin_value = info.get("total_value", 0.0)
                    plugin_cash = info.get("cash", 0.0)
                    lines.append(f"  {name}: ${plugin_value:,.2f} (cash: ${plugin_cash:,.2f})")

            # Show unassigned
            if unassigned:
                lines.append("")
                lines.append("UNASSIGNED:")
                lines.append("-" * 50)
                unassigned_cash = unassigned.get("cash", 0.0)
                unassigned_value = unassigned.get("total_value", 0.0)
                unassigned_positions = unassigned.get("positions", [])
                lines.append(f"  Cash: ${unassigned_cash:,.2f}")
                lines.append(f"  Positions: {len(unassigned_positions)} (${unassigned_value - unassigned_cash:,.2f})")

            lines.append("=" * 50)
            message = "\n".join(lines)

            return CommandResult(
                status=CommandStatus.SUCCESS,
                message=message,
                data=data,
            )
        except Exception as e:
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Failed to get summary: {e}",
            )

    def _get_plugin_holdings(self):
        """Get holdings for all registered plugins"""
        if not self.engine.plugin_executive:
            return {}

        try:
            return self.engine.plugin_executive.get_holdings_summary()
        except Exception as e:
            logger.warning(f"Failed to get plugin holdings: {e}")
            return {}

    def handle_liquidate(self, args: List[str]):
        """Handle 'liquidate' command"""
        from .command_server import CommandResult, CommandStatus

        with self._liquidation_lock:
            if self._liquidation_in_progress:
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message="Liquidation already in progress",
                )
            self._liquidation_in_progress = True

        confirm = "--confirm" in args
        symbols = [a for a in args if not a.startswith("--")]

        portfolio = self.engine.portfolio
        positions = portfolio.positions

        if not positions:
            self._liquidation_in_progress = False
            return CommandResult(
                status=CommandStatus.SUCCESS,
                message="No positions to liquidate",
            )

        if symbols:
            positions = [p for p in positions if p.symbol in symbols]
            if not positions:
                self._liquidation_in_progress = False
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message=f"Symbol(s) not found: {', '.join(symbols)}",
                )

        total_value = sum(p.market_value for p in positions)
        sell_list = [(p.symbol, p.quantity, p.market_value) for p in positions]

        if not confirm:
            self._liquidation_in_progress = False
            sell_info = ", ".join(f"{s[0]}:{s[1]:.0f}" for s in sell_list)
            return CommandResult(
                status=CommandStatus.SUCCESS,
                message=f"Would sell: {sell_info} (${total_value:,.2f}). Use --confirm to execute.",
                data={
                    "dry_run": True,
                    "positions": [{"symbol": s, "qty": q, "value": v} for s, q, v in sell_list],
                    "total_value": total_value,
                },
            )

        # Execute liquidation (flag already set above)
        order_ids = []
        errors = []

        try:
            for pos in positions:
                if pos.contract and pos.quantity > 0:
                    order_id = portfolio.place_market_order(
                        contract=_smart_routed(pos.contract),
                        action="SELL",
                        quantity=pos.quantity,
                        operator_id=portfolio.manual_operator_id,
                    )
                    if order_id:
                        order_ids.append(order_id)
                    else:
                        errors.append(f"Failed to place order for {pos.symbol}")
        finally:
            self._liquidation_in_progress = False

        if errors:
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Partial liquidation: {len(order_ids)} orders, {len(errors)} failed",
                data={"order_ids": order_ids, "errors": errors},
            )

        return CommandResult(
            status=CommandStatus.SUCCESS,
            message=f"Liquidation initiated: {len(order_ids)} sell orders",
            data={"order_ids": order_ids, "total_value": total_value},
        )

    def handle_sell(self, args: List[str]):
        """Handle 'sell' command"""
        from .command_server import CommandResult, CommandStatus

        if len(args) < 2:
            return CommandResult(
                status=CommandStatus.ERROR,
                message="Usage: sell SYMBOL QTY [--confirm]",
            )

        symbol = args[0].upper()
        qty_arg = args[1].lower()
        confirm = "--confirm" in args

        portfolio = self.engine.portfolio
        pos = portfolio.get_position(symbol)
        if not pos:
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"No position in {symbol}",
            )

        if qty_arg == "all":
            quantity = pos.quantity
        else:
            try:
                quantity = float(qty_arg)
            except ValueError:
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message=f"Invalid quantity: {qty_arg}",
                )

        if quantity > pos.quantity:
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Cannot sell {quantity}, only have {pos.quantity}",
            )

        est_value = quantity * pos.current_price

        if not confirm:
            return CommandResult(
                status=CommandStatus.SUCCESS,
                message=f"Would sell {quantity:.0f} {symbol} (~${est_value:,.2f}). Use --confirm to execute.",
                data={"dry_run": True, "symbol": symbol, "quantity": quantity, "est_value": est_value},
            )

        order_id = portfolio.place_market_order(
            contract=_smart_routed(pos.contract),
            action="SELL",
            quantity=quantity,
            operator_id=portfolio.manual_operator_id,
        )

        if order_id:
            return CommandResult(
                status=CommandStatus.SUCCESS,
                message=f"Sell order placed: {quantity:.0f} {symbol} (order {order_id})",
                data={"order_id": order_id, "symbol": symbol, "quantity": quantity},
            )
        else:
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Failed to place sell order for {symbol}",
            )

    def handle_buy(self, args: List[str]):
        """Handle 'buy' command"""
        from .command_server import CommandResult, CommandStatus

        if len(args) < 2:
            return CommandResult(
                status=CommandStatus.ERROR,
                message="Usage: buy SYMBOL QTY [--confirm]",
            )

        symbol = args[0].upper()
        confirm = "--confirm" in args

        try:
            quantity = float(args[1])
        except ValueError:
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Invalid quantity: {args[1]}",
            )

        portfolio = self.engine.portfolio
        pos = portfolio.get_position(symbol)
        if pos and pos.contract:
            contract = _smart_routed(pos.contract)
            est_price = pos.current_price
        else:
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"No existing position for {symbol}. Cannot determine contract.",
            )

        est_value = quantity * est_price

        if not confirm:
            return CommandResult(
                status=CommandStatus.SUCCESS,
                message=f"Would buy {quantity:.0f} {symbol} (~${est_value:,.2f}). Use --confirm to execute.",
                data={"dry_run": True, "symbol": symbol, "quantity": quantity, "est_value": est_value},
            )

        order_id = portfolio.place_market_order(
            contract=contract,
            action="BUY",
            quantity=quantity,
            operator_id=portfolio.manual_operator_id,
        )

        if order_id:
            return CommandResult(
                status=CommandStatus.SUCCESS,
                message=f"Buy order placed: {quantity:.0f} {symbol} (order {order_id})",
                data={"order_id": order_id, "symbol": symbol, "quantity": quantity},
            )
        else:
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Failed to place buy order for {symbol}",
            )

    def handle_trade(self, args: List[str]):
        """Handle 'trade' command - execute trade with plugin attribution"""
        from .command_server import CommandResult, CommandStatus

        if not self.engine.plugin_executive:
            return CommandResult(
                status=CommandStatus.ERROR,
                message="Trade command requires plugin executive ",
            )

        if len(args) < 4:
            return CommandResult(
                status=CommandStatus.ERROR,
                message="Usage: trade PLUGIN ACTION SYMBOL QTY [--confirm] [--reason \"text\"]",
            )

        plugin_name = args[0]
        action = args[1].upper()
        symbol = args[2].upper()

        try:
            quantity = int(args[3])
        except ValueError:
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Invalid quantity: {args[3]}. Must be an integer.",
            )

        confirm = "--confirm" in args
        reason = "manual_trade"

        for i, arg in enumerate(args):
            if arg == "--reason" and i + 1 < len(args):
                reason = args[i + 1]
                break

        if action not in ("BUY", "SELL"):
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Invalid action: {action}. Must be BUY or SELL.",
            )

        if quantity <= 0:
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Invalid quantity: {quantity}. Must be positive.",
            )

        try:
            dry_run = not confirm
            success, order_id, message = self.engine.plugin_executive.execute_manual_trade(
                plugin_name=plugin_name,
                symbol=symbol,
                action=action,
                quantity=quantity,
                reason=reason,
                dry_run=dry_run,
                operator_id=self.engine.portfolio.manual_operator_id,
            )

            if success:
                return CommandResult(
                    status=CommandStatus.SUCCESS,
                    message=message,
                    data={
                        "plugin": plugin_name,
                        "action": action,
                        "symbol": symbol,
                        "quantity": quantity,
                        "order_id": order_id,
                        "dry_run": dry_run,
                    },
                )
            else:
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message=message,
                )
        except Exception as e:
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Trade failed: {e}",
            )

    def handle_order(self, args: List[str]):
        """
        Handle 'order' command - execute any IB order type.

        Usage:
            order ACTION SYMBOL QTY [TYPE] [options] [--confirm]

        Examples:
            order buy SPY 100                      # Market order (dry run)
            order buy SPY 100 --confirm            # Market order (execute)
            order buy SPY 100 limit 450.00         # Limit order
            order sell QQQ 50 stop 380.00          # Stop order
            order buy AAPL 25 stop-limit 175 170   # Stop-limit order
            order sell MSFT 30 trail 2.00          # Trailing stop $2
            order sell MSFT 30 trail 1%            # Trailing stop 1%
            order buy SPY 100 moc                  # Market on Close
            order sell QQQ 50 loc 380.00           # Limit on Close
        """
        from .command_server import CommandResult, CommandStatus

        # Get orders plugin
        orders_plugin = None
        if self.engine.plugin_executive:
            try:
                from plugins.orders.plugin import ORDERS_PLUGIN_NAME
                config = self.engine.plugin_executive._plugins.get(ORDERS_PLUGIN_NAME)
                if config:
                    orders_plugin = config.plugin
            except ImportError:
                pass

        if not orders_plugin:
            # Try to execute directly through portfolio if no plugin
            return self._handle_order_direct(args)

        from plugins.orders import OrderType, TimeInForce

        # Parse arguments
        if len(args) < 3:
            from plugins.orders.plugin import get_order_help
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Usage: order ACTION SYMBOL QTY [TYPE] [options] [--confirm]\n\n{get_order_help()}",
            )

        action = args[0].upper()
        symbol = args[1].upper()

        try:
            quantity = float(args[2])
        except ValueError:
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Invalid quantity: {args[2]}",
            )

        # Parse remaining arguments
        confirm = "--confirm" in args
        remaining = [a for a in args[3:] if a != "--confirm"]

        # Default order type is market
        order_type = OrderType.MARKET
        limit_price = None
        stop_price = None
        trail_amount = None
        trail_percent = None
        tif = TimeInForce.DAY

        i = 0
        while i < len(remaining):
            arg = remaining[i].lower()

            # Check for --tif option
            if arg == "--tif" and i + 1 < len(remaining):
                tif_parsed = orders_plugin.parse_tif(remaining[i + 1])
                if tif_parsed:
                    tif = tif_parsed
                i += 2
                continue

            # Check for order type
            parsed_type = orders_plugin.parse_order_type(arg)
            if parsed_type:
                order_type = parsed_type

                # Handle types that need prices
                if order_type == OrderType.LIMIT:
                    if i + 1 < len(remaining):
                        try:
                            limit_price = float(remaining[i + 1])
                            i += 1
                        except ValueError:
                            return CommandResult(
                                status=CommandStatus.ERROR,
                                message=f"Invalid limit price: {remaining[i + 1]!r}",
                            )

                elif order_type == OrderType.STOP:
                    if i + 1 < len(remaining):
                        try:
                            stop_price = float(remaining[i + 1])
                            i += 1
                        except ValueError:
                            return CommandResult(
                                status=CommandStatus.ERROR,
                                message=f"Invalid stop price: {remaining[i + 1]!r}",
                            )

                elif order_type == OrderType.STOP_LIMIT:
                    # Expects: stop-limit STOP_PRICE LIMIT_PRICE
                    if i + 2 < len(remaining):
                        try:
                            stop_price = float(remaining[i + 1])
                            limit_price = float(remaining[i + 2])
                            i += 2
                        except ValueError as e:
                            return CommandResult(
                                status=CommandStatus.ERROR,
                                message=f"Invalid stop-limit prices: {e}",
                            )

                elif order_type in (OrderType.TRAILING_STOP, OrderType.TRAILING_STOP_LIMIT):
                    # Expects: trail AMOUNT or trail PERCENT%
                    if i + 1 < len(remaining):
                        trail_str = remaining[i + 1]
                        if trail_str.endswith('%'):
                            try:
                                trail_percent = float(trail_str[:-1])
                            except ValueError:
                                return CommandResult(
                                    status=CommandStatus.ERROR,
                                    message=f"Invalid trail percent: {trail_str!r}",
                                )
                        else:
                            try:
                                trail_amount = float(trail_str)
                            except ValueError:
                                return CommandResult(
                                    status=CommandStatus.ERROR,
                                    message=f"Invalid trail amount: {trail_str!r}",
                                )
                        i += 1
                    # For trail limit, also get limit price
                    if order_type == OrderType.TRAILING_STOP_LIMIT and i + 1 < len(remaining):
                        try:
                            limit_price = float(remaining[i + 1])
                            i += 1
                        except ValueError:
                            return CommandResult(
                                status=CommandStatus.ERROR,
                                message=f"Invalid trail limit price: {remaining[i + 1]!r}",
                            )

                elif order_type in (OrderType.LIMIT_ON_CLOSE, OrderType.LIMIT_ON_OPEN):
                    if i + 1 < len(remaining):
                        try:
                            limit_price = float(remaining[i + 1])
                            i += 1
                        except ValueError:
                            return CommandResult(
                                status=CommandStatus.ERROR,
                                message=f"Invalid limit price: {remaining[i + 1]!r}",
                            )

            i += 1

        # Execute the order
        try:
            success, order_id, message = orders_plugin.execute_order(
                symbol=symbol,
                action=action,
                quantity=quantity,
                order_type=order_type,
                limit_price=limit_price,
                stop_price=stop_price,
                trail_amount=trail_amount,
                trail_percent=trail_percent,
                tif=tif,
                dry_run=not confirm,
            )

            if success:
                return CommandResult(
                    status=CommandStatus.SUCCESS,
                    message=message,
                    data={
                        "action": action,
                        "symbol": symbol,
                        "quantity": quantity,
                        "order_type": order_type.name,
                        "order_id": order_id,
                        "dry_run": not confirm,
                    },
                )
            else:
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message=message,
                )

        except Exception as e:
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Order failed: {e}",
            )

    def _handle_order_direct(self, args: List[str]):
        """Handle order command directly through portfolio (fallback)"""
        from .command_server import CommandResult, CommandStatus

        if len(args) < 3:
            return CommandResult(
                status=CommandStatus.ERROR,
                message="Usage: order ACTION SYMBOL QTY [limit PRICE] [stop PRICE] [--confirm]",
            )

        action = args[0].upper()
        symbol = args[1].upper()

        try:
            quantity = float(args[2])
        except ValueError:
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Invalid quantity: {args[2]}",
            )

        confirm = "--confirm" in args

        # Parse order type from remaining args
        order_type = "MKT"
        limit_price = 0.0
        stop_price = 0.0

        remaining = [a for a in args[3:] if a != "--confirm"]
        i = 0
        while i < len(remaining):
            arg = remaining[i].lower()
            if arg == "limit" and i + 1 < len(remaining):
                order_type = "LMT"
                try:
                    limit_price = float(remaining[i + 1])
                except ValueError:
                    pass
                i += 2
            elif arg == "stop" and i + 1 < len(remaining):
                order_type = "STP"
                try:
                    stop_price = float(remaining[i + 1])
                except ValueError:
                    pass
                i += 2
            elif arg == "stop-limit" and i + 2 < len(remaining):
                order_type = "STP LMT"
                try:
                    stop_price = float(remaining[i + 1])
                    limit_price = float(remaining[i + 2])
                except ValueError:
                    pass
                i += 3
            else:
                i += 1

        # Get contract
        portfolio = self.engine.portfolio
        pos = portfolio.get_position(symbol)
        if pos and pos.contract:
            contract = _smart_routed(pos.contract)
        else:
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"No existing position for {symbol}. Cannot determine contract.",
            )

        # Build description
        desc = f"{action} {quantity:.0f} {symbol} {order_type}"
        if limit_price > 0:
            desc += f" @ ${limit_price:.2f}"
        if stop_price > 0:
            desc += f" stop ${stop_price:.2f}"

        if not confirm:
            return CommandResult(
                status=CommandStatus.SUCCESS,
                message=f"[DRY RUN] Would place: {desc}. Use --confirm to execute.",
                data={"dry_run": True},
            )

        order_id = portfolio.place_order(
            contract=contract,
            action=action,
            quantity=quantity,
            order_type=order_type,
            limit_price=limit_price,
            stop_price=stop_price,
        )

        if order_id:
            return CommandResult(
                status=CommandStatus.SUCCESS,
                message=f"[EXECUTED] Order {order_id}: {desc}",
                data={"order_id": order_id},
            )
        else:
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Failed to place order: {desc}",
            )

    def handle_transfer(self, args: List[str]):
        """
        Handle 'transfer' command - move cash or positions between plugins.

        This is internal bookkeeping only - no actual trades are placed.

        Usage:
            transfer cash FROM_PLUGIN TO_PLUGIN AMOUNT [--confirm]
            transfer position FROM_PLUGIN TO_PLUGIN SYMBOL QTY [--confirm]
            transfer list PLUGIN                  # Show transferable assets

        Examples:
            transfer cash _unassigned momentum_5day 10000
            transfer position _unassigned momentum_5day SPY 100
            transfer list _unassigned
        """
        from .command_server import CommandResult, CommandStatus

        if not self.engine.plugin_executive:
            return CommandResult(
                status=CommandStatus.ERROR,
                message="Transfer command requires plugin executive ",
            )

        if not args:
            return CommandResult(
                status=CommandStatus.ERROR,
                message=(
                    "Usage:\n"
                    "  transfer cash FROM TO AMOUNT [--confirm]\n"
                    "  transfer position FROM TO SYMBOL QTY [--confirm]\n"
                    "  transfer list PLUGIN"
                ),
            )

        subcommand = args[0].lower()
        pe = self.engine.plugin_executive

        if subcommand == "list":
            # List transferable assets from a plugin
            if len(args) < 2:
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message="Usage: transfer list PLUGIN",
                )

            plugin_name = args[1]
            cash = pe.get_transferable_cash(plugin_name)
            positions = pe.get_transferable_positions(plugin_name)

            lines = [f"Transferable from '{plugin_name}':", f"  Cash: ${cash:,.2f}"]
            if positions:
                lines.append("  Positions:")
                for p in positions:
                    lines.append(f"    {p['symbol']}: {p['quantity']:.2f} (${p['value']:,.2f})")
            else:
                lines.append("  Positions: (none)")

            return CommandResult(
                status=CommandStatus.SUCCESS,
                message="\n".join(lines),
                data={"cash": cash, "positions": positions},
            )

        elif subcommand == "cash":
            # Transfer cash between plugins
            if len(args) < 4:
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message="Usage: transfer cash FROM TO AMOUNT [--confirm]",
                )

            from_plugin = args[1]
            to_plugin = args[2]
            confirm = "--confirm" in args

            try:
                amount = float(args[3])
            except ValueError:
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message=f"Invalid amount: {args[3]}",
                )

            if not confirm:
                return CommandResult(
                    status=CommandStatus.SUCCESS,
                    message=f"[DRY RUN] Would transfer ${amount:,.2f} from '{from_plugin}' to '{to_plugin}'. Use --confirm to execute.",
                    data={"dry_run": True, "from": from_plugin, "to": to_plugin, "amount": amount},
                )

            success, message = pe.transfer_cash(from_plugin, to_plugin, amount)
            return CommandResult(
                status=CommandStatus.SUCCESS if success else CommandStatus.ERROR,
                message=message,
                data={"from": from_plugin, "to": to_plugin, "amount": amount} if success else {},
            )

        elif subcommand == "position":
            # Transfer position between plugins
            if len(args) < 5:
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message="Usage: transfer position FROM TO SYMBOL QTY [--confirm]",
                )

            from_plugin = args[1]
            to_plugin = args[2]
            symbol = args[3].upper()
            confirm = "--confirm" in args

            try:
                quantity = float(args[4])
            except ValueError:
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message=f"Invalid quantity: {args[4]}",
                )

            if not confirm:
                return CommandResult(
                    status=CommandStatus.SUCCESS,
                    message=f"[DRY RUN] Would transfer {quantity:.2f} {symbol} from '{from_plugin}' to '{to_plugin}'. Use --confirm to execute.",
                    data={"dry_run": True, "from": from_plugin, "to": to_plugin, "symbol": symbol, "quantity": quantity},
                )

            success, message = pe.transfer_position(from_plugin, to_plugin, symbol, quantity)
            return CommandResult(
                status=CommandStatus.SUCCESS if success else CommandStatus.ERROR,
                message=message,
                data={"from": from_plugin, "to": to_plugin, "symbol": symbol, "quantity": quantity} if success else {},
            )

        else:
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Unknown transfer subcommand: {subcommand}. Use 'cash', 'position', or 'list'.",
            )

    def handle_reconcile(self, args: List[str]):
        """
        Handle 'reconcile' command - sync plugin holdings with account.

        Compares plugin holdings against actual account positions and cash.
        Reports discrepancies and adjusts plugin holdings to match reality.

        Usage:
            reconcile              # Run reconciliation and show report
            reconcile --json       # Output report as JSON
        """
        from .command_server import CommandResult, CommandStatus

        if not self.engine.plugin_executive:
            return CommandResult(
                status=CommandStatus.ERROR,
                message="Reconcile command requires plugin executive ",
            )


        try:
            pe = self.engine.plugin_executive
            report = pe.reconcile_with_account()

            if report.get("error"):
                # Refused (no portfolio, or the position snapshot has not
                # arrived since the last [re]connect). Surface it as an error
                # so the operator retries, rather than reading an empty
                # discrepancy list as "everything matches".
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message=f"Reconciliation refused: {report['error']}",
                    data={"report": report},
                )

            message = pe.format_reconciliation_report(report)

            discrepancy_count = len(report.get("discrepancies", []))
            adjustment_count = len(report.get("adjustments", []))

            return CommandResult(
                status=CommandStatus.SUCCESS,
                message=message,
                data={
                    "discrepancies": discrepancy_count,
                    "adjustments": adjustment_count,
                    "report": report,
                },
            )

        except Exception as e:
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Reconciliation failed: {e}",
            )

    def handle_historical(self, args: List[str]):
        """
        Handle 'historical' command — bars for a range THROUGH the BarStore
        cache (historical.cached_bars: read held bars, fetch only the gaps,
        write them, cover only what IB answered), returned as JSON.

        Usage:
            historical fetch SYMBOL [options]

        Options:
            --bar-size X     Bar width with spaces replaced by _: 5_mins, 1_hour,
                             1_day (default: 1_day)
            --duration X     How far back: 1_D, 1_W, 1_M, 1_Y (default: 1_W)
            --end DATETIME   End date as YYYYMMDD-HH:MM:SS UTC (default: now)
            --what X         TRADES, MIDPOINT, BID, ASK (default: TRADES)
            --no-rth         Include extended-hours bars
            --type X         Contract type: etf (default), stock, forex
            --force          Re-fetch the whole range from IB, overwriting

        Returns bars as JSON with keys:
            symbol (series name, BASE.QUOTE for a pair), bar_size, duration,
            what_to_show, use_rth, start_utc, end_utc, fetch_start_utc,
            fetch_end_utc, db_path, stats (requests/failed/fetched/stored),
            bars (list of dicts), count.
        Status is ERROR when any chunk failed: those spans stay uncovered
        and a re-run retries them.
        """
        from datetime import datetime, timezone
        from .command_server import CommandResult, CommandStatus

        if not args or args[0].lower() != "fetch":
            return CommandResult(
                status=CommandStatus.ERROR,
                message=(
                    "Usage: historical fetch SYMBOL [--bar-size X] [--duration X] "
                    "[--end DATETIME] [--what X] [--no-rth] [--type etf|stock|forex] [--force]"
                ),
            )

        if len(args) < 2:
            return CommandResult(
                status=CommandStatus.ERROR,
                message="historical fetch requires a SYMBOL argument",
            )

        symbol = args[1].upper()

        # Parse flags
        bar_size       = "1 day"
        duration       = "1 W"
        end_date_time  = ""
        what_to_show   = "TRADES"
        use_rth        = True
        contract_type  = "etf"
        force          = False

        i = 2
        while i < len(args):
            a = args[i]
            if a == "--bar-size" and i + 1 < len(args):
                bar_size = args[i + 1].replace("_", " ")
                i += 2
            elif a == "--duration" and i + 1 < len(args):
                duration = args[i + 1].replace("_", " ")
                i += 2
            elif a == "--end" and i + 1 < len(args):
                end_date_time = args[i + 1]
                i += 2
            elif a == "--what" and i + 1 < len(args):
                what_to_show = args[i + 1]
                i += 2
            elif a == "--no-rth":
                use_rth = False
                i += 1
            elif a == "--type" and i + 1 < len(args):
                contract_type = args[i + 1].lower()
                i += 2
            elif a == "--force":
                force = True
                i += 1
            else:
                i += 1

        portfolio = self.engine.portfolio
        if not portfolio or not portfolio.connected:
            return CommandResult(
                status=CommandStatus.ERROR,
                message="Not connected to IB",
            )

        # Build contract
        from .contract_builder import ContractBuilder
        if contract_type == "stock":
            contract = ContractBuilder.us_stock(symbol)
        elif contract_type == "forex":
            # SYMBOL is a pair: "EUR.USD", "USD.JPY", or bare "EUR" meaning
            # EUR.USD. This used to pass the bare symbol straight through as
            # the only argument, which raised TypeError for every forex fetch
            # ever attempted (quote_currency has no default) — and even had it
            # worked, there would have been no way to name USD.JPY, where USD
            # is the base. historical.series_symbol keys the series on the
            # full pair, so EUR.USD and USD.JPY cannot collide.
            base, _, quote = symbol.partition(".")
            contract = ContractBuilder.forex(base, quote or "USD")
        else:
            contract = ContractBuilder.etf(symbol)

        # THROUGH THE CACHE, IN THE ENGINE. This command used to make one raw
        # IB request and hand the bars to ibctl, which ran its own BarStore in
        # its own process: a second writer, keyed differently, fed ISO dates
        # the parser rejected, and — like the plugin path — unable to tell a
        # refused request from an empty one. Now it is the same call plugins
        # make (historical.cached_bars): read what is held, fetch only the
        # gaps, write them here, cover only what IB answered.
        from .bar_store import parse_duration, resolve_db_path, shared_store
        from .historical import cached_bars, series_symbol
        try:
            end_dt = (datetime.strptime(end_date_time, "%Y%m%d-%H:%M:%S")
                      .replace(tzinfo=timezone.utc) if end_date_time
                      else datetime.now(timezone.utc))
            start_dt = end_dt - parse_duration(duration)
        except ValueError as exc:
            return CommandResult(status=CommandStatus.ERROR, message=str(exc))

        stats: dict = {}
        fetch_start_utc = datetime.now(timezone.utc)
        try:
            records = cached_bars(portfolio, shared_store(), contract, start_dt, end_dt,
                                  bar_size, what_to_show, use_rth, force=force,
                                  timeout=120.0, stats=stats)
        except Exception as exc:
            logger.exception("historical fetch failed")
            return CommandResult(status=CommandStatus.ERROR,
                                 message=f"historical fetch failed: {exc}")
        fetch_end_utc = datetime.now(timezone.utc)

        bar_dicts = [
            {
                # ISO-8601 UTC for display; the store keeps IB's original.
                "date":      _iso_bar_date(b.date),
                "open":      float(b.open),
                "high":      float(b.high),
                "low":       float(b.low),
                "close":     float(b.close),
                "volume":    int(b.volume),
                "wap":       float(b.wap or 0.0),
                "bar_count": int(b.bar_count or 0),
            }
            for b in records
        ]
        series = series_symbol(contract)
        data = {
            "symbol":          series,
            "bar_size":        bar_size,
            "duration":        duration,
            "what_to_show":    what_to_show,
            "use_rth":         use_rth,
            "start_utc":       start_dt.strftime("%Y-%m-%dT%H:%M:%S"),
            "end_utc":         end_dt.strftime("%Y-%m-%dT%H:%M:%S"),
            "fetch_start_utc": fetch_start_utc.strftime("%Y-%m-%dT%H:%M:%S"),
            "fetch_end_utc":   fetch_end_utc.strftime("%Y-%m-%dT%H:%M:%S"),
            "db_path":         str(resolve_db_path()),
            "stats":           stats,
            "bars":            bar_dicts,
            "count":           len(bar_dicts),
        }
        if stats.get("failed"):
            return CommandResult(
                status=CommandStatus.ERROR,
                message=(f"{stats['failed']} request(s) for {series} failed and were "
                         f"left uncovered; {len(bar_dicts)} bar(s) available — "
                         f"re-run to retry"),
                data=data,
            )
        return CommandResult(
            status=CommandStatus.SUCCESS,
            message=(f"{len(bar_dicts)} bars for {series} ({bar_size}, {duration}): "
                     f"{stats.get('stored', 0)} stored from {stats.get('requests', 0)} "
                     f"IB request(s), rest from cache"),
            data=data,
        )

    def handle_pause(self, args: List[str]):
        """Handle 'pause' command - pause algorithm/plugin execution"""
        from .command_server import CommandResult, CommandStatus

        self.engine.pause()
        return CommandResult(
            status=CommandStatus.SUCCESS,
            message="Engine paused (data still flowing)",
        )

    def handle_resume(self, args: List[str]):
        """Handle 'resume' command - resume algorithm/plugin execution"""
        from .command_server import CommandResult, CommandStatus

        self.engine.resume()
        return CommandResult(
            status=CommandStatus.SUCCESS,
            message="Engine resumed",
        )

    def handle_stop(self, args: List[str]):
        """Handle 'stop' or 'shutdown' command"""
        import asyncio
        from .command_server import CommandResult, CommandStatus

        logger.info("Shutdown requested via command")
        loop = getattr(self.engine, "_loop", None)
        if loop is not None and loop.is_running():
            asyncio.run_coroutine_threadsafe(self.engine.stop(), loop)
        else:
            # Fallback: set shutdown event directly if loop isn't captured yet
            self.engine._shutdown_event.set()

        return CommandResult(
            status=CommandStatus.SUCCESS,
            message="Shutdown initiated",
        )

    def handle_plugin(self, args: List[str]):
        """Handle 'plugin' command - plugin control"""
        from .command_server import CommandResult, CommandStatus

        if not self.engine.plugin_executive:
            return CommandResult(
                status=CommandStatus.ERROR,
                message="Plugin executive not available ",
            )

        if not args:
            return CommandResult(
                status=CommandStatus.ERROR,
                message="Usage: plugin <list|status|start|stop|freeze|resume|trigger|dump> [name]",
            )

        subcommand = args[0].lower()
        subargs = args[1:]
        pe = self.engine.plugin_executive

        if subcommand == "list":
            plugin_names = pe.plugins  # List of plugin instance IDs
            status_list = {}
            lines = []
            for iid in sorted(plugin_names):
                status = pe.get_plugin_status(iid)
                if status:
                    is_system = status.get("is_system_plugin", False)
                    state = _display_state(status["state"])
                    enabled = status["enabled"]
                    plugin_name = status["name"]
                    slot = status["slot"]
                    short_id = iid[:8]

                    # Display label: "name" or "name:slot" if slot differs
                    label = plugin_name if slot == plugin_name else f"{plugin_name}:{slot}"

                    # Format: label  short-uuid  [STATE] (system) [disabled]
                    parts = [f"  {label:<24} {short_id}  [{state}]"]
                    if is_system:
                        parts.append("(system)")
                    if not enabled:
                        parts.append("[disabled]")
                    lines.append(" ".join(parts))

                    status_list[iid] = {
                        "name": plugin_name,
                        "slot": slot,
                        "state": state,
                        "is_system_plugin": is_system,
                        "enabled": enabled,
                        "run_count": status["run_count"],
                    }

            n = len(plugin_names)
            message = f"{n} plugin{'s' if n != 1 else ''}:\n" + "\n".join(lines)
            return CommandResult(
                status=CommandStatus.SUCCESS,
                message=message,
                data={"plugins": status_list},
            )

        elif subcommand == "status" and subargs:
            status = pe.get_plugin_status(subargs[0])
            if status:
                return CommandResult(
                    status=CommandStatus.SUCCESS,
                    message=f"Plugin '{subargs[0]}': {_display_state(status['state'])}  (id: {status.get('instance_id', 'n/a')})",
                    data=status,
                )
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Plugin '{subargs[0]}' not found",
            )

        elif subcommand == "start" and subargs:
            if pe.start_plugin(subargs[0]):
                return CommandResult(
                    status=CommandStatus.SUCCESS,
                    message=f"Plugin '{subargs[0]}' started",
                )
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Failed to start plugin '{subargs[0]}'",
            )

        elif subcommand == "stop" and subargs:
            if pe.stop_plugin(subargs[0]):
                return CommandResult(
                    status=CommandStatus.SUCCESS,
                    message=f"Plugin '{subargs[0]}' stopped",
                )
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Failed to stop plugin '{subargs[0]}'",
            )

        elif subcommand == "freeze" and subargs:
            if pe.freeze_plugin(subargs[0]):
                return CommandResult(
                    status=CommandStatus.SUCCESS,
                    message=f"Plugin '{subargs[0]}' frozen",
                )
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Failed to freeze plugin '{subargs[0]}'",
            )

        elif subcommand == "resume" and subargs:
            if pe.resume_plugin(subargs[0]):
                return CommandResult(
                    status=CommandStatus.SUCCESS,
                    message=f"Plugin '{subargs[0]}' resumed",
                )
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Failed to resume plugin '{subargs[0]}'",
            )

        elif subcommand == "enable" and subargs:
            if pe.enable_plugin(subargs[0], True):
                return CommandResult(
                    status=CommandStatus.SUCCESS,
                    message=f"Plugin '{subargs[0]}' enabled",
                )
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Plugin '{subargs[0]}' not found",
            )

        elif subcommand == "disable" and subargs:
            if pe.enable_plugin(subargs[0], False):
                return CommandResult(
                    status=CommandStatus.SUCCESS,
                    message=f"Plugin '{subargs[0]}' disabled",
                )
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Plugin '{subargs[0]}' not found",
            )

        elif subcommand == "trigger" and subargs:
            result = pe.trigger_plugin(subargs[0])
            if result:
                signals_count = len(result.actionable_signals) if result.signals else 0
                return CommandResult(
                    status=CommandStatus.SUCCESS,
                    message=f"Plugin '{subargs[0]}' triggered: {signals_count} signals",
                )
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Plugin '{subargs[0]}' not found",
            )

        elif subcommand == "dump":
            if not subargs:
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message="Usage: plugin dump NAME_OR_ID",
                )
            iid, config = pe._resolve_plugin(subargs[0])
            if not config:
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message=f"Plugin '{subargs[0]}' not found",
                )

            plugin = config.plugin
            holdings = plugin.get_effective_holdings()

            open_orders = []
            for oid, po in pe._pending_orders.items():
                if po.plugin_name == plugin.name:
                    open_orders.append({
                        "order_id": oid,
                        "symbol": po.signal.symbol,
                        "action": po.signal.action,
                        "quantity": po.signal.quantity,
                        "status": po.status,
                        "created_at": po.created_at.isoformat(),
                    })

            name = plugin.slot
            data = {
                "plugin": name,
                "cash": holdings.get("cash", 0.0),
                "positions": holdings.get("positions", []),
                "open_orders": open_orders,
            }

            # Build text summary
            lines = [f"Plugin '{name}' dump:"]
            lines.append(f"  Cash: ${data['cash']:,.2f}")
            if data["positions"]:
                lines.append(f"  Positions ({len(data['positions'])}):")
                for p in data["positions"]:
                    lines.append(
                        f"    {p['symbol']:<8} {p['quantity']:>10,.0f} "
                        f"cost=${p.get('cost_basis', 0):>10,.2f} "
                        f"price=${p.get('current_price', 0):>10,.2f} "
                        f"value=${p.get('market_value', 0):>12,.2f}"
                    )
            else:
                lines.append("  Positions: (none)")
            if open_orders:
                lines.append(f"  Open orders ({len(open_orders)}):")
                for o in open_orders:
                    lines.append(
                        f"    #{o['order_id']} {o['action']} "
                        f"{o['symbol']} x{o['quantity']} [{o['status']}]"
                    )
            else:
                lines.append("  Open orders: (none)")

            return CommandResult(
                status=CommandStatus.SUCCESS,
                message="\n".join(lines),
                data=data,
            )

        elif subcommand == "request" and len(subargs) >= 2:
            name = subargs[0]
            request_type = subargs[1]
            payload = {}
            if len(subargs) >= 3:
                import json as _json
                try:
                    payload = _json.loads(subargs[2])
                except Exception as e:
                    return CommandResult(
                        status=CommandStatus.ERROR,
                        message=f"Invalid JSON payload: {e}",
                    )

            _, config = pe._resolve_plugin(name)
            if not config:
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message=f"Plugin '{name}' not found",
                )

            try:
                result = config.plugin.handle_request(request_type, payload)
            except Exception as e:
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message=f"Plugin request error: {e}",
                )

            if result.get("success"):
                return CommandResult(
                    status=CommandStatus.SUCCESS,
                    message=result.get("message", f"Plugin '{name}' handled '{request_type}'"),
                    data=result.get("data", {}),
                )
            return CommandResult(
                status=CommandStatus.ERROR,
                message=result.get("message", f"Plugin '{name}' returned failure for '{request_type}'"),
                data=result.get("data", {}),
            )

        elif subcommand == "load" and subargs:
            module_or_path = subargs[0]

            # Normalise: convert filesystem path to dotted module name
            if "/" in module_or_path or module_or_path.endswith(".py"):
                from pathlib import Path as _Path
                p = _Path(module_or_path.rstrip("/"))
                if p.suffix == ".py":
                    p = p.parent           # strip plugin.py → dir
                parts: List[str] = []
                while p.name:
                    parts.insert(0, p.name)
                    parent = p.parent
                    if not (parent / "__init__.py").exists():
                        break
                    p = parent
                module_name = ".".join(parts)
            else:
                module_name = module_or_path

            try:
                import importlib as _il
                # Always evict the module (and any submodules) from sys.modules
                # so that each "plugin load" picks up the latest code on disk.
                _prefix = module_name + "."
                _stale = [k for k in sys.modules if k == module_name or k.startswith(_prefix)]
                for _k in _stale:
                    del sys.modules[_k]
                module = _il.import_module(module_name)

                from plugins.base import PluginBase
                plugin_class = None
                for _attr_name, _obj in vars(module).items():
                    if (
                        isinstance(_obj, type)
                        and issubclass(_obj, PluginBase)
                        and _obj is not PluginBase
                        and not _attr_name.startswith("_")
                    ):
                        plugin_class = _obj
                        break

                if plugin_class is None:
                    return CommandResult(
                        status=CommandStatus.ERROR,
                        message=f"No PluginBase subclass found in '{module_name}'",
                    )

                plugin_instance = plugin_class(
                    portfolio=self.engine.portfolio,
                    message_bus=self.engine.message_bus,
                )

                from .plugin_executive import ExecutionMode
                from pathlib import Path as _Path2
                pe.register_plugin(
                    plugin_instance,
                    execution_mode=ExecutionMode.MANUAL,
                    enabled=True,
                )

                # Record source_file so the registry can persist lifecycle status
                cfg = pe._plugins.get(plugin_instance.instance_id)
                if cfg and hasattr(module, "__file__") and module.__file__:
                    src = _Path2(module.__file__)
                    # Resolve plugin.py → its parent package directory
                    if src.name == "plugin.py" or src.stem == src.parent.name:
                        src = src.parent
                    cfg.source_file = src

                return CommandResult(
                    status=CommandStatus.SUCCESS,
                    message=f"Loaded plugin '{plugin_instance.name}' from {module_name}",
                    data={
                        "plugin_name": plugin_instance.name,
                        "instance_id": plugin_instance.instance_id,
                        "module": module_name,
                    },
                )

            except Exception as exc:
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message=f"Failed to load plugin from '{module_or_path}': {exc}",
                )

        elif subcommand == "unload" and subargs:
            name = subargs[0]
            if pe.unload_plugin(name):
                return CommandResult(
                    status=CommandStatus.SUCCESS,
                    message=f"Plugin '{name}' unloaded",
                )
            return CommandResult(
                status=CommandStatus.ERROR,
                message=f"Plugin '{name}' not found or could not be unloaded",
            )

        elif subcommand == "export" and subargs:
            import json as _json
            name = subargs[0]
            file_arg = subargs[1] if len(subargs) > 1 else None
            data = pe.export_plugin(name)
            if data is None:
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message=f"Plugin '{name}' not found",
                )
            if file_arg:
                try:
                    from pathlib import Path as _Path
                    _Path(file_arg).write_text(_json.dumps(data, indent=2, default=str))
                    return CommandResult(
                        status=CommandStatus.SUCCESS,
                        message=f"Plugin '{name}' exported to {file_arg}",
                        data={"file": file_arg, "slot": data["slot"]},
                    )
                except Exception as exc:
                    return CommandResult(
                        status=CommandStatus.ERROR,
                        message=f"Failed to write export file: {exc}",
                    )
            # No file — return data inline
            return CommandResult(
                status=CommandStatus.SUCCESS,
                message=f"Plugin '{name}' exported",
                data=data,
            )

        elif subcommand == "import" and subargs:
            import json as _json
            file_arg = subargs[0]
            slot_override = subargs[1] if len(subargs) > 1 else None
            try:
                from pathlib import Path as _Path
                raw = _Path(file_arg).read_text()
                data = _json.loads(raw)
            except Exception as exc:
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message=f"Failed to read import file: {exc}",
                )
            result = pe.import_plugin(data, slot_override=slot_override)
            if result is None:
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message=f"Import failed — check engine log for details",
                )
            return CommandResult(
                status=CommandStatus.SUCCESS,
                message=(
                    f"Imported '{result['plugin_name']}' as slot '{result['slot']}' "
                    f"({result['instance_id'][:8]})"
                ),
                data=result,
            )

        elif subcommand == "instruments" and subargs:
            from plugins.base import PluginInstrument
            isub = subargs[0].lower()
            iargs = subargs[1:]

            if isub == "list" and iargs:
                name = iargs[0]
                instruments = pe.get_plugin_instruments(name)
                if instruments is None:
                    return CommandResult(
                        status=CommandStatus.ERROR,
                        message=f"Plugin '{name}' not found",
                    )
                _, config = pe._resolve_plugin(name)
                compliance = getattr(config.plugin, "INSTRUMENT_COMPLIANCE", False) if config else False
                return CommandResult(
                    status=CommandStatus.SUCCESS,
                    message=f"{len(instruments)} instrument(s) for '{name}'",
                    data={
                        "instruments": [i.to_dict() for i in instruments],
                        "compliance": compliance,
                    },
                )

            elif isub == "add" and len(iargs) >= 2:
                name, symbol = iargs[0], iargs[1].upper()
                flags = iargs[2:]
                # Parse optional flags
                inst_name = symbol
                weight = 0.0
                min_weight = 0.0
                max_weight = 100.0
                exchange = "SMART"
                currency = "USD"
                sec_type = "STK"
                enabled = True
                i = 0
                while i < len(flags):
                    f = flags[i]
                    if f == "--name" and i + 1 < len(flags):
                        inst_name = flags[i + 1]; i += 2
                    elif f == "--weight" and i + 1 < len(flags):
                        weight = float(flags[i + 1]); i += 2
                    elif f == "--min-weight" and i + 1 < len(flags):
                        min_weight = float(flags[i + 1]); i += 2
                    elif f == "--max-weight" and i + 1 < len(flags):
                        max_weight = float(flags[i + 1]); i += 2
                    elif f == "--exchange" and i + 1 < len(flags):
                        exchange = flags[i + 1]; i += 2
                    elif f == "--currency" and i + 1 < len(flags):
                        currency = flags[i + 1]; i += 2
                    elif f == "--sec-type" and i + 1 < len(flags):
                        sec_type = flags[i + 1]; i += 2
                    elif f == "--disabled":
                        enabled = False; i += 1
                    else:
                        i += 1
                inst = PluginInstrument(
                    symbol=symbol, name=inst_name,
                    weight=weight, min_weight=min_weight, max_weight=max_weight,
                    enabled=enabled, exchange=exchange, currency=currency,
                    sec_type=sec_type,
                )
                if pe.add_plugin_instrument(name, inst):
                    return CommandResult(
                        status=CommandStatus.SUCCESS,
                        message=f"Instrument '{symbol}' added to '{name}'",
                    )
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message=f"Plugin '{name}' not found",
                )

            elif isub == "remove" and len(iargs) >= 2:
                name, symbol = iargs[0], iargs[1].upper()
                if pe.remove_plugin_instrument(name, symbol):
                    return CommandResult(
                        status=CommandStatus.SUCCESS,
                        message=f"Instrument '{symbol}' removed from '{name}'",
                    )
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message=f"Plugin '{name}' not found or symbol '{symbol}' not registered",
                )

            elif isub in ("enable", "disable") and len(iargs) >= 2:
                name, symbol = iargs[0], iargs[1].upper()
                enabled = (isub == "enable")
                if pe.set_plugin_instrument_enabled(name, symbol, enabled):
                    state = "enabled" if enabled else "disabled"
                    return CommandResult(
                        status=CommandStatus.SUCCESS,
                        message=f"Instrument '{symbol}' {state} in '{name}'",
                    )
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message=f"Plugin '{name}' not found or symbol '{symbol}' not registered",
                )

            elif isub == "clear" and iargs:
                name = iargs[0]
                if pe.clear_plugin_instruments(name):
                    return CommandResult(
                        status=CommandStatus.SUCCESS,
                        message=f"All instruments cleared from '{name}'",
                    )
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message=f"Plugin '{name}' not found",
                )

            elif isub == "reload" and iargs:
                name = iargs[0]
                count = pe.reload_plugin_instruments(name)
                if count is not None:
                    return CommandResult(
                        status=CommandStatus.SUCCESS,
                        message=f"Reloaded {count} instrument(s) for '{name}'",
                    )
                return CommandResult(
                    status=CommandStatus.ERROR,
                    message=f"Plugin '{name}' not found",
                )

            return CommandResult(
                status=CommandStatus.ERROR,
                message=(
                    "Usage: plugin instruments list|add|remove|enable|disable|clear|reload NAME [SYM] [flags]"
                ),
            )

        return CommandResult(
            status=CommandStatus.ERROR,
            message=f"Unknown plugin subcommand: {subcommand}",
        )


if __name__ == "__main__":
    sys.exit(main())
