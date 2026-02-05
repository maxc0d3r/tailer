const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const fs = require('fs');
const path = require('path');
const chokidar = require('chokidar');
const { program } = require('commander');
const { spawn } = require('child_process');

program
    .option('-p, --port <port>', 'Port to run server on', '30000')
    .option('-d, --dir <directory>', 'Directory to watch', '.')
    .option('--daemon', 'Run in background', false)
    .allowUnknownOption()
    .parse(process.argv);

const options = program.opts();

if (options.daemon) {
    let spawnArgs = [];

    // Always pass process.argv[1] (script path) to ensure child process has valid argv[1]
    // In pkg, this is the snapshot path. Pkg bootstrap might need it if it relies on argv length or specific position.
    spawnArgs = [process.argv[1], ...process.argv.slice(2).filter(arg => arg !== '--daemon')];

    const out = fs.openSync('./daemon.log', 'a');
    const err = fs.openSync('./daemon.log', 'a');

    const child = spawn(process.execPath, spawnArgs, {
        detached: true,
        cwd: process.cwd(),
        stdio: ['ignore', out, err]
    });

    console.log(`Server started in background (PID: ${child.pid})`);
    child.unref();
    process.exit(0);
}

const app = express();
const server = http.createServer(app);
const io = new Server(server);

const PORT = parseInt(options.port);
const WATCH_DIR = options.dir;

// Resolve directory
const absWatchDir = path.resolve(WATCH_DIR);

if (!fs.existsSync(absWatchDir)) {
    console.error(`Directory not found: ${absWatchDir}`);
    process.exit(1);
}

console.log(`Watching directory: ${absWatchDir}`);

io.on('connection', (socket) => {
    socket.on('list-files', (callback) => {
        fs.readdir(absWatchDir, (err, files) => {
            if (err) {
                return callback({ error: 'Unable to read directory' });
            }
            // Filter only files
            const onlyFiles = files.filter(f => {
                try {
                    return fs.statSync(path.join(absWatchDir, f)).isFile();
                } catch (e) {
                    return false;
                }
            });
            callback({ files: onlyFiles });
        });
    });

    let watcher = null;
    let currentFile = null;
    let fileBytesRead = 0;

    // Helper for filtering
    const matchFilter = (lineContent, queryObj, timeFilter) => {
        let parsed;
        try {
            parsed = JSON.parse(lineContent);
        } catch (e) { return false; }

        // Date Filtering
        if (timeFilter) {
            const timeVal = parsed[timeFilter.key || 'timestamp'];
            if (!timeVal) return false;
            const date = new Date(timeVal);
            if (isNaN(date.getTime())) return false;

            if (timeFilter.start) {
                const startDate = new Date(timeFilter.start);
                if (date < startDate) return false;
            }
            if (timeFilter.end) {
                const endDate = new Date(timeFilter.end);
                if (date > endDate) return false;
            }
        }

        if (!queryObj) return true;

        for (const [key, value] of Object.entries(queryObj)) {
            const actualValue = parsed[key];

            // Check if value looks like a regex: "/pattern/flags"
            if (typeof value === 'string' && value.startsWith('/') && value.lastIndexOf('/') > 0) {
                const lastSlash = value.lastIndexOf('/');
                const pattern = value.substring(1, lastSlash);
                const flags = value.substring(lastSlash + 1);
                try {
                    const regex = new RegExp(pattern, flags);
                    if (!regex.test(actualValue)) return false;
                    continue;
                } catch (e) {
                    // Fallback
                }
            }

            if (actualValue !== value) return false;
        }
        return true;
    };

    socket.on('start-tail', (data) => {
        let fileName = data;
        let lines = 0;
        let query = null;
        let timeFilter = null;

        if (typeof data === 'object') {
            fileName = data.fileName;
            lines = data.lines || 0;
            if (data.query) {
                try {
                    query = JSON.parse(data.query);
                } catch (e) {
                    socket.emit('error', 'Invalid JSON query format');
                    return;
                }
            }
            if (data.timeFilter) {
                timeFilter = data.timeFilter;
            }
        }

        if (watcher) {
            watcher.close();
        }

        const filePath = path.join(absWatchDir, fileName);
        currentFile = filePath;

        if (!fs.existsSync(filePath)) {
            socket.emit('error', 'File does not exist');
            return;
        }

        const stats = fs.statSync(filePath);
        let startPosition = stats.size;

        if (lines === -1) {
            startPosition = 0;
        } else if (lines > 0) {
            const fd = fs.openSync(filePath, 'r');
            if (query || timeFilter) {
                startPosition = findStartPositionWithQuery(fd, stats.size, lines, query, timeFilter);
            } else {
                // Standard backward scan for newlines
                const bufferSize = 1024;
                let position = stats.size;
                let linesFound = 0;

                while (position > 0 && linesFound < lines) {
                    const readSize = Math.min(position, bufferSize);
                    position -= readSize;
                    const buffer = Buffer.alloc(readSize);
                    fs.readSync(fd, buffer, 0, readSize, position);

                    for (let i = buffer.length - 1; i >= 0; i--) {
                        if (buffer[i] === 10) { // \n
                            linesFound++;
                            if (linesFound === lines + 1) {
                                startPosition = position + i + 1;
                                break;
                            }
                        }
                    }
                    if (position === 0 && linesFound <= lines) {
                        startPosition = 0;
                    }
                }
            }
            fs.closeSync(fd);
        }

        fileBytesRead = stats.size;

        // Initial read
        if (startPosition < stats.size) {
            const stream = fs.createReadStream(filePath, {
                start: startPosition,
                end: stats.size
            });

            let buffer = '';
            stream.on('data', (chunk) => {
                if (!query && !timeFilter) {
                    socket.emit('file-change', chunk.toString());
                } else {
                    buffer += chunk.toString();
                    const parts = buffer.split('\n');
                    buffer = parts.pop();
                    for (const line of parts) {
                        if (matchFilter(line, query, timeFilter)) {
                            socket.emit('file-change', line + '\n');
                        }
                    }
                }
            });

            stream.on('end', () => {
                if ((query || timeFilter) && buffer) {
                    if (matchFilter(buffer, query, timeFilter)) {
                        socket.emit('file-change', buffer + '\n');
                    }
                }
            });
        }

        watcher = chokidar.watch(filePath, { usePolling: true, interval: 100 });

        watcher.on('change', async () => {
            const stats = fs.statSync(filePath);
            if (stats.size > fileBytesRead) {
                const stream = fs.createReadStream(filePath, {
                    start: fileBytesRead,
                    end: stats.size
                });

                let buffer = '';
                stream.on('data', (chunk) => {
                    if (!query && !timeFilter) {
                        socket.emit('file-change', chunk.toString());
                    } else {
                        buffer += chunk.toString();
                        const parts = buffer.split('\n');
                        buffer = parts.pop();
                        for (const line of parts) {
                            if (matchFilter(line, query, timeFilter)) {
                                socket.emit('file-change', line + '\n');
                            }
                        }
                    }
                });

                stream.on('end', () => {
                    if ((query || timeFilter) && buffer) {
                        if (matchFilter(buffer, query, timeFilter)) {
                            socket.emit('file-change', buffer + '\n');
                        }
                    }
                    fileBytesRead = stats.size;
                });
            } else if (stats.size < fileBytesRead) {
                fileBytesRead = stats.size;
                socket.emit('file-change', '\n[File Truncated]\n');
            }
        });
    });

    socket.on('disconnect', () => {
        if (watcher) {
            watcher.close();
        }
    });
});

server.listen(PORT, () => {
});

// Helper to find start position by scanning backwards and filtering
function findStartPositionWithQuery(fd, fileSize, linesToFind, queryObj, timeFilter) {
    const bufferSize = 4096;
    let position = fileSize;
    let linesFound = 0;
    let leftover = ''; // String content from the "future" (right side)

    while (position > 0 && linesFound < linesToFind) {
        const readSize = Math.min(position, bufferSize);
        position -= readSize;
        const buffer = Buffer.alloc(readSize);
        fs.readSync(fd, buffer, 0, readSize, position);

        // Combine with previous leftover
        const chunkStr = buffer.toString() + leftover;
        const parts = chunkStr.split('\n');

        // The first part is potentially incomplete (belongs to previous chunk to the left)
        leftover = parts.shift();

        // Iterate remaining parts in reverse
        for (let i = parts.length - 1; i >= 0; i--) {
            const line = parts[i];
            // Skip empty lines (often resulting from trailing newlines)
            if (line.trim() === '') continue;

            let matched = false;
            let parsed;
            try {
                parsed = JSON.parse(line);
                matched = true;
            } catch (e) {
                matched = false;
            }

            if (matched && timeFilter) {
                const timeVal = parsed[timeFilter.key || 'timestamp'];
                if (!timeVal) matched = false;
                else {
                    const date = new Date(timeVal);
                    if (isNaN(date.getTime())) matched = false;
                    else {
                        if (timeFilter.start && date < new Date(timeFilter.start)) matched = false;
                        if (timeFilter.end && date > new Date(timeFilter.end)) matched = false;
                    }
                }
            }

            if (matched && queryObj) {
                for (const [key, value] of Object.entries(queryObj)) {
                    const actualValue = parsed[key];

                    // Check if value looks like a regex: "/pattern/flags"
                    if (typeof value === 'string' && value.startsWith('/') && value.lastIndexOf('/') > 0) {
                        const lastSlash = value.lastIndexOf('/');
                        const pattern = value.substring(1, lastSlash);
                        const flags = value.substring(lastSlash + 1);
                        try {
                            const regex = new RegExp(pattern, flags);
                            if (!regex.test(actualValue)) {
                                matched = false;
                                break;
                            }
                            continue;
                        } catch (e) {
                            // Fallback
                        }
                    }

                    if (actualValue !== value) {
                        matched = false;
                        break;
                    }
                }
            }

            if (matched) {
                linesFound++;
                if (linesFound === linesToFind) {
                    // We found the Nth matching line.
                    // We return the position of the start of the current chunk
                    // This is an approximation that ensures we include the line.
                    return position;
                }
            }
        }
    }
    return 0;
}
