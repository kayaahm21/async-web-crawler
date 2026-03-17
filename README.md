# 🕸️ PyCrawler: Async Web Crawler & Local Search Engine

An advanced, high-performance, asynchronous web crawler and local search engine built entirely with standard Python libraries. Designed for robustness, PyCrawler features a true Producer-Consumer architecture, interactive CLI, and resilient SQLite backend to effortlessly crawl, index, and query the web.

---

## ✨ Key Features

- **🚀 True Producer-Consumer Architecture**: Employs a dedicated background feeder task and lightweight "dumb" worker pool to decouple link discovery from memory queue ingestion. This completely eliminates queue starvation and deadlocks.
- **💾 SQLite WAL Mode Validation**: Uses SQLite's Write-Ahead Logging (WAL) to allow high-throughput concurrent database writes from the crawler fleet without blocking read queries from the search index.
- **🛡️ Robust Backpressure Handling**: The bounded `asyncio.Queue` naturally throttles link discovery. If workers process pages slower than links are found, the feeder automatically slows down, preventing unbounded memory growth.
- **⏳ Strict Rate Limiting & Error Visibility**: Implements absolute 1-second mandatory delays per worker and captures explicit HTTP target errors (e.g., 429 Rate Limits, 404 Not Found), preventing DDoS behavior and "flying blind" during crashes.
- **🛡️ HTML / Unicode Resilience**: Gracefully skips massive binary files, safely handles missing charset headers, and automatically recovers from malformed Unicode decoding errors.
- **🛑 Crash-Resilient Resumes**: Maintains a persistent SQLite queue of discovered links. If you stop the crawler (`Ctrl+C` or EOF), it securely stores the queue state to resume seamlessly exactly where it left off on the next run.

---

## 🛠️ Installation

PyCrawler requires **zero external dependencies** outside of the Python standard library.  
Requires Python 3.8+.

```bash
# Clone the repository
git clone https://github.com/yourusername/pycrawler.git
cd pycrawler

# Run the CLI
python main.py
```

---

## 💻 Interactive CLI Usage

Launch the shell environment by running:
```bash
python main.py
```
You will enter an interactive prompt (`crawler> `) supporting the following commands:

### `index` - Start Crawling
Initiates the asynchronous web crawler. Can be run interactively or inline.

**Interactive Mode:**
Simply type `index` and the system will prompt you for configuration:
```text
crawler> index
Origin URL [https://example.com]: https://python.org
Max Depth [2]: 3
Hit Rate (requests/sec per worker) [5.0]: 2.5
Queue Capacity [500]: 1000
Max URLs to visit (0=unlimited) [0]: 500
```

**Inline Mode:**
```bash
crawler> index https://python.org 3 2.5 1000 500
```

### Discovery & Search
- **`search <query>`**: Instantly queries the SQLite database for indexed URLs and page titles matching your keyword.  
  *Example: `search PEP`*
- **`list`**: Returns the top 50 most recently crawled pages in the database.
- **`status`**: Displays real-time tracking metrics (Active Workers, Pages Crawled, Failed Pages, DB Size, Hit Rate, etc.).
- **`clear`**: Purges the index and resets the entire database.

### Controls
- **`stop`**: Gracefully signals all background crawler workers to halt and persists the queue state.
- **`exit`**: Closes the engine.

---

## 🏗️ Architecture Overview

The system is designed to handle concurrency with strict separation of concerns, heavily utilizing Python's `asyncio` combined with a `ThreadPoolExecutor` for blocking IO (HTTP requests and SQLite commits).

```mermaid
graph TD;
    DB[(SQLite Database\nQueue & Pages)]
    Feeder((Background Feeder\nTask))
    Queue[Bounded asyncio.Queue]
    
    W1[Worker 1]
    W2[Worker 2]
    WN[Worker N]
    
    DB -- "polls pending URLs" --> Feeder
    Feeder -- "blocks on full" --> Queue
    
    Queue -- "gets URL" --> W1
    Queue -- "gets URL" --> W2
    Queue -- "gets URL" --> WN
    
    W1 -- "HTTP GET\n(1s Rate Limit)" --> Internet((Internet))
    Internet -- "HTML content" --> W1
    
    W1 -- "extracts links" --> DB
    W1 -- "saves content" --> DB
```

1. **Database Enqueue**: When workers fetch a page, they extract outgoing hyperlinks and immediately push them entirely into the SQLite `queue` table. They **do not** touch the memory queue.
2. **Feeder Polling**: A secluded `_feeder()` task eternally polls SQLite for `pending` URLs.
3. **Bounded Memory Queue**: The feeder pushes URLs into an `asyncio.Queue(maxsize)`. If the queue is full, the feeder simply `await` blocks. This ensures the database acts as our infinite disk-queue, while memory maintains a strict budget.
4. **Dumb Workers**: The worker fleet continuously `get()` from the memory queue, process the HTTP payload asynchronously via ThreadPool, write to disk, sleep for 1 second, and repeat.

---

## 🧪 Testing

The repository features comprehensive unit tests verifying duplicate tracking, backpressure constraints, interactive CLI prompt validation, and the resilience of the HTML parser.

```bash
python -m unittest discover -s tests -v
```
