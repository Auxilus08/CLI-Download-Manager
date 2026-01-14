# High-Performance Download Manager

Pure Python (standard library only) multi-threaded download manager showcasing concurrency, networking, and resilient design.

## Features
- Up to 8 parallel chunks with smart segmentation
- Resume support (via `.part` + `.meta`) for range-capable servers
- Exponential backoff retries
- Real-time progress bar with speed/ETA
- Final hash verification
- Clean interrupt handling (Ctrl+C saves progress)
- Fallback to single-threaded if server lacks range support

## Usage
```bash
python download_manager.py <URL> [output_file] [--threads N] [--hash type:value]
