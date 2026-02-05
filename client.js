#!/usr/bin/env node

const io = require('socket.io-client');
const inquirer = require('inquirer');
const fs = require('fs');
const { program } = require('commander');

program
    .option('-h, --host <url>', 'Server URL', 'http://localhost:30000')
    .option('-n, --lines <n>', 'Number of lines to tail from end (default: 0). Use -1 for all lines.', '0')
    .option('-f, --file <filename>', 'File to tail directly')
    .option('-q, --query <query>', 'JSON query filter (e.g. \'{"level":"error"}\')')
    .option('-o, --output <filepath>', 'Output file path')
    .option('--after <date>', 'Filter logs after date (ISO or parseable)')
    .option('--before <date>', 'Filter logs before date')
    .option('--time-key <key>', 'Key for timestamp in JSON', 'timestamp')
    .parse(process.argv);

const options = program.opts();
const socket = io(options.host);

console.log(`Connecting to ${options.host}...`);

let outputStream = null;

if (options.output) {
    try {
        outputStream = fs.createWriteStream(options.output, { flags: 'a' });
        console.log(`Outputting to ${options.output}`);
    } catch (e) {
        console.error(`Error opening output file: ${e.message}`);
        process.exit(1);
    }
}

const startTailing = (fileName) => {
    console.log(`Tailing ${fileName}...`);
    if (options.query) console.log(`Filter: ${options.query}`);
    console.log('-----------------------------------');

    const linesToFetch = parseInt(options.lines);
    const payload = { fileName, lines: linesToFetch };

    if (options.query) {
        payload.query = options.query;
    }

    if (options.after || options.before) {
        payload.timeFilter = {
            key: options.timeKey
        };
        if (options.after) payload.timeFilter.start = options.after;
        if (options.before) payload.timeFilter.end = options.before;
    }

    socket.emit('start-tail', payload);

    socket.on('file-change', (data) => {
        if (outputStream) {
            outputStream.write(data);
        } else {
            process.stdout.write(data);
        }
    });

    socket.on('error', (msg) => {
        console.error('Server Error:', msg);
        if (options.file) process.exit(1); // Exit if direct file fail
    });
};

socket.on('connect', () => {
    console.log('Connected to server!');

    if (options.file) {
        startTailing(options.file);
    } else {
        // Request file list
        socket.emit('list-files', (response) => {
            if (response.error) {
                console.error('Error:', response.error);
                process.exit(1);
            }

            if (!response.files || response.files.length === 0) {
                console.log('No files found in the watched directory.');
                process.exit(0);
            }

            inquirer.prompt([
                {
                    type: 'list',
                    name: 'file',
                    message: 'Select a file to tail:',
                    choices: response.files
                }
            ]).then((answers) => {
                startTailing(answers.file);
            });
        });
    }
});

socket.on('connect_error', (err) => {
    console.error('Connection error:', err.message);
    process.exit(1);
});

// Handle graceful exit
process.on('SIGINT', () => {
    console.log('\nStopping tail...');
    socket.disconnect();
    process.exit(0);
});
