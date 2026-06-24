import http.server
import socketserver
import webbrowser
import threading
import time
import sys

PORT = 8000

class CleanRequestHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, format, *args):
        # Keep the terminal clean by ignoring default GET log prints
        pass

def start_browser():
    # Wait a moment for server initialization
    time.sleep(0.8)
    url = f"http://localhost:{PORT}/index.html"
    print(f"\n[INFO] Auto-launching browser at: {url}")
    webbrowser.open(url)

def run_server():
    socketserver.TCPServer.allow_reuse_address = True
    try:
        with socketserver.TCPServer(("", PORT), CleanRequestHandler) as httpd:
            print("==================================================")
            print("  KAFKAVIZ: APACHE KAFKA INTERACTIVE SIMULATOR    ")
            print("==================================================")
            print(f" Server active at: http://localhost:{PORT}")
            print(" Press Ctrl+C to terminate.")
            print("==================================================")
            
            # Run browser in daemon thread
            threading.Thread(target=start_browser, daemon=True).start()
            
            httpd.serve_forever()
    except Exception as e:
        print(f"[ERROR] Could not start server: {e}")
        sys.exit(1)

if __name__ == "__main__":
    try:
        run_server()
    except KeyboardInterrupt:
        print("\n[INFO] Server stopped. Exiting.")
        sys.exit(0)
