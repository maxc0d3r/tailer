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

    socket.on('start-tail', (data) => {
        let fileName = data;
        let lines = 0;

        if (typeof data === 'object') {
            fileName = data.fileName;
            lines = data.lines || 0;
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
            // Read backwards to find start position
            const bufferSize = 1024;
            let position = stats.size;
            let linesFound = 0;
            const fd = fs.openSync(filePath, 'r');

            while (position > 0 && linesFound < lines) {
                const readSize = Math.min(position, bufferSize);
                position -= readSize;
                const buffer = Buffer.alloc(readSize);
                fs.readSync(fd, buffer, 0, readSize, position);

                // Count newlines in this chunk
                // We iterate backwards through the buffer
                for (let i = buffer.length - 1; i >= 0; i--) {
                    if (buffer[i] === 10) { // \n
                        linesFound++;
                        if (linesFound === lines + 1) { // +1 because we want to include the line content, so we start *after* the (N+1)th newline from end
                            startPosition = position + i + 1;
                            break;
                        }
                    }
                }

                if (position === 0 && linesFound <= lines) {
                    startPosition = 0; // Reached start of file
                }
            }
            fs.closeSync(fd);
        }

        fileBytesRead = stats.size; // Initialize to current size for watching new changes

        // If we need to send initial content
        if (startPosition < stats.size) {
            const stream = fs.createReadStream(filePath, {
                start: startPosition,
                end: stats.size
            });

            stream.on('data', (chunk) => {
                socket.emit('file-change', chunk.toString());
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

                stream.on('data', (chunk) => {
                    socket.emit('file-change', chunk.toString());
                });

                stream.on('end', () => {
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
