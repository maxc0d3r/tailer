#!/usr/bin/env node

const io = require('socket.io-client');
const inquirer = require('inquirer');
const { program } = require('commander');

program
    .option('-h, --host <url>', 'Server URL', 'http://localhost:30000')
    .parse(process.argv);

const options = program.opts();
const socket = io(options.host);

console.log(`Connecting to ${options.host}...`);

socket.on('connect', () => {
    console.log('Connected to server!');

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
            console.log(`Tailing ${answers.file}...`);
            console.log('-----------------------------------');

            socket.emit('start-tail', answers.file);

            socket.on('file-change', (data) => {
                process.stdout.write(data);
            });

            socket.on('error', (msg) => {
                console.error('Server Error:', msg);
            });
        });
    });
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
