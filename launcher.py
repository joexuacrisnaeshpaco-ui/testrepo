import os
import sys
import time
import socket
import shutil
import tempfile
import subprocess
import urllib.request

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
APP_PATH = os.path.join(BASE_DIR, "app.py")
UPDATER_PATH = os.path.join(BASE_DIR, "updater.py")


def get_free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def find_browser():
    """Find Microsoft Edge or Google Chrome on Windows (with cross-platform fallbacks)."""
    candidates = [
        r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
        r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
        r"C:\Program Files\Google\Chrome\Application\chrome.exe",
        r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
        os.path.join(
            os.environ.get("LOCALAPPDATA", ""),
            r"Google\Chrome\Application\chrome.exe",
        ),
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
        "/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge",
    ]
    for path in candidates:
        if path and os.path.exists(path):
            return path
    return (
        shutil.which("msedge")
        or shutil.which("chrome")
        or shutil.which("google-chrome")
        or shutil.which("chromium")
    )


def wait_for_server(url, timeout=15):
    start = time.time()
    while time.time() - start < timeout:
        try:
            with urllib.request.urlopen(f"{url}/health", timeout=1) as resp:
                if resp.status == 200:
                    return True
        except Exception:
            time.sleep(0.15)
    return False


def kill_process_tree(proc):
    if proc and proc.poll() is None:
        if os.name == "nt":
            subprocess.run(
                ["taskkill", "/F", "/T", "/PID", str(proc.pid)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        else:
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()


def run_initial_sync():
    """Runs updater.py before opening the UI so Excel and charts start with fresh data."""
    if not os.path.exists(UPDATER_PATH):
        return False
    print("[1/4] Syncing latest PSE market data into test_data.xlsx ...")
    try:
        result = subprocess.run(
            [sys.executable, UPDATER_PATH],
            cwd=BASE_DIR,
            timeout=45,
        )
        return result.returncode == 0
    except Exception as exc:
        print(f"Warning: Live sync failed ({exc}). Continuing with existing workbook data.")
        return False


def main():
    browser_path = find_browser()
    if not browser_path:
        print("Error: Could not find Microsoft Edge or Google Chrome.")
        return

    run_initial_sync()

    port = get_free_port()
    url = f"http://127.0.0.1:{port}"
    print(f"[2/4] Starting PSE Market Updates on {url} ...")

    app_proc = subprocess.Popen(
        [
            sys.executable,
            APP_PATH,
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--skip-initial-sync",
        ],
        cwd=BASE_DIR,
    )

    if not wait_for_server(url):
        kill_process_tree(app_proc)
        print("Error: Local app server did not respond in time.")
        return

    # Fresh profile directory per launch prevents Edge/Chrome from exiting early
    profile_dir = tempfile.mkdtemp(prefix="watchlist_popup_")
    print(f"[3/4] Launching pop-up window via {os.path.basename(browser_path)} ...")

    browser_proc = subprocess.Popen(
        [
            browser_path,
            f"--app={url}",
            f"--user-data-dir={profile_dir}",
            "--window-size=916,729",
            "--no-first-run",
            "--no-default-browser-check",
            "--disable-extensions",
        ]
    )

    print("[4/4] Pop-up running. Close the window or click 'Got it' to exit.")

    try:
        while True:
            if app_proc.poll() is not None:
                print("App exited ('Got it' / 'Done' / 'Close' clicked). Closing pop-up...")
                break
            if browser_proc.poll() is not None:
                print("Pop-up window closed. Stopping local server...")
                break
            time.sleep(0.2)
    finally:
        kill_process_tree(browser_proc)
        kill_process_tree(app_proc)
        shutil.rmtree(profile_dir, ignore_errors=True)
        print("Shutdown complete.")


if __name__ == "__main__":
    main()