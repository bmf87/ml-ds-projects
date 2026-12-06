// 
// CS585 Project 4 - Problem 3 - Model the records and relationships in Figure 1
// by: Brett Favro
// 
// Setup to run from mongosh - run via
// test>load("/home/cs585/shared_folder/project4/src/problem3.js");
//


//
// [Project 4 - Problem 3.1]: Create Parent-Referencing model for categories collection
//

// Initialize directories
const projectDir = "/home/cs585/shared_folder/project4";
const dmlDir = projectDir + "/dml";
const scriptsDir = projectDir + "/src";


// CRUD Operation:: Initialize parent-child model collection
print("--- Problem 3.1: Initializing parent-referencing model collection ---");
load(dmlDir + "/db.categories_pr.model.js");


//
// [Project 4 - Problem 3.1]: Query to report the ancestors of "MongoDB" and their level in hierarchy
//

print("--- Problem 3.1: Querying ancestors of 'MongoDB' and reporting levels ---");
var results = [];
// Starting node: MongoDB
var current = db.categories.findOne({ 
	_id: "MongoDB"
 });

var level = 0;

// Traverse parent-child hierarchy
while (current && current.parent != null) {

    // Find parent document
    var ancestor = db.categories.findOne({
        _id: current.parent
    });

    // Stop if parent doc doesn't exist
    if (!ancestor) break;
    else level++;

    // Add ancestor and calculate level 
    results.push({
        Name: ancestor._id,
        Level: level
    });

    // Move to next parent/level
    current = ancestor;
}
// Display to stdout
printjson(results);


//
// [Project 4 - Problem 3.2]: Write a query that reports the height of the tree of the parent-referencing model 
//

print("--- Problem 3.2: Querying Tree Height of parent-referencing model from `Books`---");
var stack = [];
var item = db.categories.findOne({
    _id: "Books"
});

// Starting node has depth 1
stack.push({
    doc: item,
    depth: 1
});

// Track max depth
var maxDepth = 0;

while (stack.length > 0) {

    var current = stack.pop();

    // Update max depth
    maxDepth = Math.max(maxDepth, current.depth);

    // Get children
    var children = db.categories.find({
        parent: current.doc._id
    });

    while (children.hasNext()) {
        var child = children.next();
        stack.push({
            doc: child,
            depth: current.depth + 1
        });
    }
}
// Display to stdout
printjson({ Height: maxDepth });


//
// [Project 4 - Problem 3.3]: Create a Child-Referencing model for the categories collection (naming categories2 to avoid collision)
//  

// CRUD Operation:: Initialize child-referencing model collection
print("--- Problem 3.3: Initializing child-referencing model collection ---");
load(dmlDir + "/db.categories2_cr.model.js");


//
// [Project 4 - Problem 3.3]: Query to report the descendants of "Books" using the Child-Referencing Model
//  

print("--- Problem 3.3: Querying descendants of `Books` in the child-referencing model ---");
// Solution Output: orders based on the modelled tree
// Respect parent doc's children array and NOT rely on MongoDB's doc retrieval order (arbitrary)
//   - Uses findOne vs previous solution of find: _id: { $in: current.children }
//   - Preserves stack (LIFO/push/pop) strategy with recursion by pushing children in reverse order 
var results = [];
var stack = [];

var current = db.categories2.findOne({
    _id: "Books"
});

if (current) {
    stack.push(current);
}

while (stack.length > 0) {
    var current = stack.pop();

    // Process children in reverse order
    for (var i = current.children.length - 1; i >= 0; i--) {
        var child = db.categories2.findOne({
            _id: current.children[i]
        });

        if (child) {
            stack.push(child);
        }
    }

    // Add to results
    for (var i = 0; i < current.children.length; i++) {
        results.push(current.children[i]);
    }
}
// Display to stdout
printjson(results);