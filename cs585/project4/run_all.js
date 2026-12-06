
//
// CS585 Project 4 - Run All Scripts
// by: Brett Favro
// 
// Convenience script to run all problem scripts in sequential order
// Script will:
//  - Sequentially execute all problem scripts for Project 4
//  - Save output to a file
// 
// Setup to run from mongosh - run via 
// test>load("/home/cs585/shared_folder/project4/run_all.js");
//

const fs = require('fs');
const util = require('util');

// Initialize directories
const outPath = '/home/cs585/shared_folder/project4/output.txt';
const projectDir = '/home/cs585/shared_folder/project4/';
const scriptsDir = projectDir + "/src";

// Clear/create the output file
fs.writeFileSync(outPath, '');

// Centralized output function
function logOutput(message) {
    fs.appendFileSync(outPath, message + '\n');
}

print("--- Running All Project 4 Scripts ---");

// Save original functions
const origPrint = print;
const origPrintJson = printjson;

print = (...args) => {
    logOutput(args.join(' '));
};

printjson = (obj) => {
    // Print cursor results instead of internal cursor details
    const value = obj != null && typeof obj.toArray === 'function'
        ? obj.toArray()
        : obj;

    logOutput(util.inspect(value, {
        depth: null,
        colors: false
    }));
};

try {
    print("\n--- Beginning Execution of [Problem 1] ---\n");
    load(scriptsDir + "/problem1.js");

    print("\n--- Beginning Execution of [Problem 2] ---\n");
    load(scriptsDir + "/problem2.js");

    print("\n--- Beginning Execution of [Problem 3] ---\n");
    load(scriptsDir + "/problem3.js");

    print("\n--- All Project 4 Scripts Ran Successfully ---");

} catch (err) {

    print("\nERROR: " + err.message);

} finally {

    // Restore original functions
    print = origPrint;
    printjson = origPrintJson;

}

origPrint("\n--- Output saved to: " + outPath + " ---");