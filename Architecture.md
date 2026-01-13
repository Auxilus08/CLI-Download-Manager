                                      +-------------------+
                                      |   CLI (argparse)  |
                                      +-------------------+
                                                 |
                                                 V
                                      +-------------------+
                                      |  DownloadManager  |  (Orchestrator)
                                      | - Server info     |
                                      | - Chunk planning  |
                                      | - Resume handling |
                                      | - File/meta setup |
                                      | - Progress/UI     |
                                      | - Executor mgmt   |
                                      +-------------------+
                                                 |
          +--------------------------------------+-------------------------------+
          |                                      |                               |
          V                                      V                               V
  +----------------+                     +----------------+             +-------------------+
  |   Task Queue   | <-------------------| Chunk Workers  |             |  UI Thread        |
  | (Queue[Chunk]) |   (missing chunks)  | (ThreadPool)   |             | (ANSI progress)   |
  +----------------+                     +----------------+             +-------------------+
          ^                                      |                               ^
          |                                      |                               |
          +--------------------------------------+                               |
                                                 |                               |
                                                 V                               |
                                      +-------------------+                      |
                                      | Shared Resources  |<---------------------+
                                      | - fd (.part file) |
                                      | - completed set   |
                                      | - ProgressTracker |
                                      | - shutdown_event  |
                                      +-------------------+

Data Flow:
URL → HEAD requests (redirects handled) → server info (size, Accept-Ranges)
→ Calculate optimal chunks (≤8, based on file size)
→ Load/save resume state via .part + .meta.json
→ Missing chunks → task_queue
→ Workers: ranged GET → stream → os.pwrite(offset) → file
→ Update progress + mark complete → save .meta
→ All complete → rename .part → output, verify hash

Special Case (no Accept-Ranges):
- Forced to 1 chunk, no Range header, sequential write from 0
- No resume support (full re-download on retry/interrupt)

Threading Model:
- Producer: DownloadManager puts tasks
- Consumers: ThreadPoolExecutor workers (up to max_threads)
- Separate daemon thread for real-time ANSI progress display
- Locks only for progress & completed set updates
- Clean shutdown on KeyboardInterrupt with progress save