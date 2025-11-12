# ============================================================
# pexcon/core.py  —  Python Execution Context Core
# ============================================================
# Foundation layer: establishes directories, databases, and persistence
# but does not yet run a kernel or import Pixies.

import os, sys, json, time, argparse, asyncio, importlib, traceback


# -----------------------------
# Utility
# -----------------------------

def extend_unique(L, L2):
    """Extend list L with items from L2, preserving order and uniqueness."""
    seen = set(L)
    for x in L2:
        if x not in seen:
            L.append(x)
            seen.add(x)
    return L


# -----------------------------
# Logging
# -----------------------------

def log(tags, msg, data=None):
    """
    Core PExCon logging entry point.

    Args:
        tags: str | list[str]
            Whitespace-separated tags describing what this message relates to.
            Example: "pexcon boot" or ["pexcon", "kernel"]
        msg: str
            Human-readable message for the log.
        data: dict | None
            Optional structured data attached to the event.

    Implementation (Layer 1):
        Currently just prints to stdout.  In future layers this will
        push structured entries into a thread-safe queue for Tkinter or
        file-based visualization.
    """
    if isinstance(tags, (list, tuple)):
        tag_str = " ".join(tags)
    else:
        tag_str = str(tags)
    # Basic, readable console print.  Future versions will enqueue instead.
    print(f"[{tag_str}] {msg}")
    if data is not None:
        print("   data:", data)


# -----------------------------
# Paths and directories
# -----------------------------
ROOT_DIR = os.path.abspath(".")

# Persistent data lives here.
DATA_DIR = os.path.join(ROOT_DIR, "data")

# STATE_PATH:
#   Holds information *critical for the operation of pexcon itself* —
#   things that must survive PAUSE/RESUME cycles and crashes.
#   Example keys:  "loaded_pixies", "delay".
STATE_PATH = os.path.join(DATA_DIR, "pexcon_state.json")

# JSON_PATH:
#   General permanent data store that Pixies may write to.
#   Large, messy, and application-level — not part of kernel logic.
JSON_PATH = os.path.join(DATA_DIR, "json_db.json")

def ensure_data_dir():
    """Create the data directory if missing."""
    if not os.path.exists(DATA_DIR):
        os.makedirs(DATA_DIR)
        log("pexcon", f"created data directory: {DATA_DIR}")


# -----------------------------
# JSON File I/O
# -----------------------------

def load_json(path, default=None):
    """Load JSON file from disk. Return {} if missing or invalid."""
    log("pexcon io", f"loading {path}")
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        log("pexcon io", f"file not found: {path}")
        return default
    except Exception as e:
        log("pexcon io error", f"error reading {path}: {e}")
        raise


def save_json(path, data, *, compact=False):
    """Save JSON to disk. If compact=True, no indentation."""
    log("pexcon io", f"saving {path}")
    try:
        with open(path, "w", encoding="utf-8") as f:
            if compact:
                json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
            else:
                json.dump(data, f, ensure_ascii=False, indent=2)
    except Exception as e:
        log("pexcon io error", f"error writing {path}: {e}")
        raise


# -----------------------------
# Databases
# -----------------------------

# state_db:
#   Persistent system-level state retained across runs.
#   Pixies must never directly modify state_db, or session_db.
#   Keys:
#     "loaded_pixies" : [str] — Pixie module names that were previously loaded.
#         Used to decide INIT vs. RESUME.
#     "delay"         : float — delay in seconds between kernel ticks.
state_db = {}

# session_db:
#   Ephemeral runtime state. Not persisted.
#   Pixies must never directly modify state_db, or session_db.
#   Keys:
#     "pixies_to_load": [str] - Pixie names queued to load this session.
#     "holds"         : [str] - Names of active holds preventing shutdown.
#     "pause_flag"    : [bool] - Request a PAUSE (graceful stop).
session_db = {
    "pixies_to_load": [],
    "holds": [],
    "pause_flag": False,
}

# json_db:
#   Permanent general-purpose store for Pixies.
#   Potentially large; not read by kernel except for persistence.
#   Pixies may modify this dictionary freely.
json_db = {}

# -----------------------------
# State normalization
# -----------------------------

def _normalize_state_db():
    """Ensure required keys exist in the persistent state_db."""
    state_db.setdefault("loaded_pixies", [])
    state_db.setdefault("delay", 0.1)


# -----------------------------
# Pixie Operations
# -----------------------------

def pixie_import(name):
    """Import or reimport a Pixie module by name."""
    log("pexcon import", f"Request to import pixie: {name}")

    in_sys_modules = name in sys.modules
    in_loaded_pixies = name in state_db["loaded_pixies"]

    if in_sys_modules:
        if in_loaded_pixies:
            s = f"Pixie '{name}' already loaded; skipping re-init."
            log("pexcon import", s)
            return sys.modules[name]
        else:
            s = f"Warning! Pixie '{name}' imported outside PExCon. INIT'ing."
            log("pexcon import warning", s)
            kind = "INIT"
            mod = sys.modules[name]
    else:
        if in_loaded_pixies:
            s = f"Pixie '{name}' found in loaded_pixies; RESUME'ing."
            log("pexcon import", s)
            kind = "RESUME"
        else:
            s = f"Pixie '{name}' not found in loaded_pixies; INIT'ing."
            log("pexcon import", s)
            kind = "INIT"
        mod = importlib.import_module(name)

    _maybe_call_pexcon_message(mod, kind)

    if not in_loaded_pixies:
        state_db["loaded_pixies"].append(name)

    return mod


def _maybe_call_pexcon_message(mod, kind):
    """If the module defines pexcon_message(kind), call it."""
    fn = getattr(mod, "pexcon_message", None)
    if callable(fn):
        log("pexcon message", f"Sending {kind} → {mod.__name__}")
        try:
            fn(kind)
        except Exception as e:
            tb = traceback.format_exc()
            log("pexcon message error",
                f"Error delivering {kind} to {mod.__name__}: {e}\n{tb}")
    else:
        log("pexcon message skip", f"No callable pexcon_message in {mod.__name__}")


def _broadcast(kind: str):
    """Send a lifecycle message to every loaded pixie, in load order."""
    for name in state_db["loaded_pixies"]:
        mod = sys.modules.get(name)
        if not mod:
            # This is a serious invariant break- surface it loudly.
            msg = f"Loaded pixie '{name}' missing from sys.modules during {kind} broadcast."
            log("pexcon bradcast FATAL", msg)
            raise RuntimeError(msg)
        _maybe_call_pexcon_message(mod, kind)


def _persist():
    """Write durable databases to disk."""
    save_json(STATE_PATH, state_db, compact=False)   # readable
    save_json(JSON_PATH, json_db, compact=True)      # compact & possibly huge
    log("pexcon persist", "state_db + json_db saved")



# -----------------------------
# Runtime Management
# -----------------------------

# --- Hold Management ---

def add_hold(name: str):
    """Register a hold to prevent shutdown."""
    if name not in session_db["holds"]:
        session_db["holds"].append(name)
        log("pexcon hold", f"Added hold: {name}")
    else:
        log("pexcon hold skip", f"Hold already active: {name}")
    log("pexcon hold", f"Current holds: {session_db['holds']}")


def release_hold(name: str):
    """Release a hold. When holds are empty, shutdown may proceed."""
    if name in session_db["holds"]:
        session_db["holds"].remove(name)
        log("pexcon hold", f"Removed hold: {name}")
    else:
        log("pexcon hold skip", f"No such hold: {name}")
    if not session_db["holds"]:
        log("pexcon hold", "All holds released — kernel may shut down.")
    else:
        log("pexcon hold", f"Remaining holds: {session_db['holds']}")


# --- Pixie Load Processing ---

def process_pixie_load_queue():
    """
    Import all pending pixies in session_db["pixies_to_load"].
    Each new pixie receives INIT (if first load) or RESUME.
    Clears the queue afterward.
    """
    to_load = list(session_db["pixies_to_load"])
    if not to_load:
        log("pexcon loader", "No pixies to load this cycle.")
        return []

    session_db["pixies_to_load"].clear()
    loaded = []

    for name in to_load:
        try:
            log("pexcon loader", f"Loading pixie: {name}")
            mod = pixie_import(name)
            loaded.append(mod)
        except Exception as e:
            tb = traceback.format_exc()
            log("pexcon loader error", f"Error loading {name}: {e}\n{tb}")

    log("pexcon loader", f"Loaded {len(loaded)} pixies this pass.")
    return loaded


# -----------------------------
# Main execution
# -----------------------------

async def run_kernel():
    """
    Async core loop.
    - First, process any queued pixies (INIT/RESUME).
    - Then tick: load new pixies, check holds, sleep.
    - Exit when: (pause requested) OR (no holds AND no queued loads).

main() → _run_kernel_owning_loop() → run_kernel()
           │                          │
           │                          └── manages all pixie imports / exit
           └── handles KeyboardInterrupt → pause_flag

    """
    log("pexcon kernel", "Kernel starting main loop.")

    while True:
        # Process any pixies added during runtime.
        process_pixie_load_queue()

        # Check termination conditions
        no_holds = not session_db["holds"]
        nothing_pending = not session_db["pixies_to_load"]

        if session_db["pause_flag"]:
            log("pexcon kernel", "Pause flag set - exiting loop.")
            break
        if no_holds and nothing_pending:
            log("pexcon kernel", "No holds and nothing pending - exiting loop.")
            break

        # Tick delay (in seconds)
        await asyncio.sleep(state_db["delay"])

    log("pexcon kernel", "Kernel loop complete.")


# -----------------------------
# Boot Startup
# -----------------------------

def boot():
    """
    Prepare environment:
      - Ensure data directory exists.
      - Load persistent databases from disk.
      - Normalize persistent keys.
      - Initialize ephemeral session data.
    """
    log("pexcon boot", "Booting system...")

    assert len(state_db) == 0
    assert len(json_db) == 0
    
    args = session_db["args"]
    delay, import_pixie = args["delay"], args["import_pixie"]
    
    ensure_data_dir()  # might move this to save/teardown

    state_db.update(load_json(STATE_PATH, {}))
    json_db.update(load_json(JSON_PATH, {}))
    _normalize_state_db()
    
    log("pexcon boot", f"state_db loaded with {len(state_db['loaded_pixies'])} pixies")
    log("pexcon boot", f"json_db loaded with {len(json_db)} entries")

    # Apply delay override from args
    if delay is not None:
        state_db["delay"] = delay
        log("pexcon boot args", f"Overriding delay: {delay}")

    # Seed pixies to load from args
    if import_pixie:
        extend_unique(session_db["pixies_to_load"], import_pixie)
        log("pexcon boot args", f"Queued pixies: {import_pixie}")

    # Send pixies to load from previous state.
    extend_unique(session_db["pixies_to_load"], state_db["loaded_pixies"])


def _run_kernel_owning_loop():
    """
    Own an event loop, run kernel, and handle Ctrl-C as a PAUSE request.
    We do NOT cancel tasks; we let the kernel exit cooperatively.
    """
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(run_kernel())
    except KeyboardInterrupt:
        log("pexcon kbinterrupt", "KeyboardInterrupt → requesting PAUSE")
        pause()
        # give kernel a chance to exit gracefully
        try:
            loop.run_until_complete(run_kernel())
        except KeyboardInterrupt:
            log("pexcon", "Second Ctrl-C — proceeding to immediate PAUSE persist")
    finally:
        loop.close()


# --- User-requested Pause ---

def pause():
    """Request a graceful stop (PAUSE)."""
    session_db["pause_flag"] = True
    log("pexcon pause", "pause requested")


# --- Internal-directed Shutdown ---

def _shutdown_internal(kind: str):
    """Internal only: perform final phase (braodcast + persist)."""
    if kind not in ("PAUSE", "END"):
        raise ValueError(kind)
    log("pexcon shutdown", f"begin {kind}")
    _broadcast(kind)
    _persist()
    log("pexcon shutdown", f"complete {kind}")



# -----------------------------
# Main startup
# -----------------------------

def parse_args(argv=None):
    """Parse command-line arguments for PExCon.

    If argv is None, uses sys.argv[1:].
    Returns argparse.Namespace.
    """
    p = argparse.ArgumentParser(add_help=True)
    p.add_argument("--import-pixie", action="append", default=[],
                   help="Import and initialize specified pixie module(s).")
    p.add_argument("--delay", type=float, default=None,
                   help="Override tick delay (seconds).")
    p.add_argument("--tkinter", action="store_true",
                   help="Run in Tkinter mainloop mode (transfers control).")
    args = p.parse_args(argv)
    log("pexcon args", f"Parsed args: {args}")
    return args


def main(argv=None):
    # Parse args → store in session_db
    session_db["args"] = vars(parse_args(argv))

    # Boot (loads state/json DBs, applies delay, queues CLI pixies)
    boot()
    log("pexcon", "System boot complete.")
    
    # Run kernel until PAUSE or holds drop to zero
    _run_kernel_owning_loop()

    # Decide PAUSE vs END
    _shutdown_internal("PAUSE" if session_db["pause_flag"] else "END")


if __name__ == "__main__":
    sys.modules["pexcon"] = sys.modules["__main__"]
    main()
