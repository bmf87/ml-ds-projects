
// 
// CS585 Project 4 - Problem 1 - CRUD Operations on the bios Collection
// by: Brett Favro
// 
// Setup to run from mongosh - run via 
// test>load("/home/cs585/shared_folder/project4/src/problem1.js");
//


//
// [Project 4 - Problem 1.1]: Insert new records into the bios collection and verify
//

// Initialize directories
const projectDir = "/home/cs585/shared_folder/project4";
const dmlDir = projectDir + "/dml";
const scriptsDir = projectDir + "/src";

// Initialize bios collection
//  run load("db.bios.init_collection.js") in mogosh to create the bios collection
print("--- Problem 1.1: Initializing modified bios collection ---");
load(dmlDir + "/db.bios.init_collection.js");

// Verify document count after loading initial collection:  load(dmlDir + "/db.bios.init_collection.js")

print("--- Problem 1.1 Verification: Document count after initializing collection ---");
printjson(db.bios.countDocuments());

// Write a CRUD Operation that inserts the following 2x new records into the collection
//  a. run load("db.bios.add_to_collection.js") in mogosh to insert the new records
print("--- Problem 1.1: Adding 2 new records to bios collection ---");
load(dmlDir + "/db.bios.add_to_collection.js");


// Verify document count after loading additional records into the collection:  load(dmlDir + "/db.bios.add_to_collection.js")
print("--- Problem 1.1 Verification: Check document count again - after adding new records ---");
printjson(db.bios.countDocuments());


// Verification:: Return all documents with only the name field, sorted by _id in ASC order
print("--- Problem 1.1 Final Verification: Return all documents, but just name field." +
	"\n\tSorted by _id in ASC order ---");
printjson(db.bios.find({}, { name: 1 }).sort({ _id: 1 }).toArray());


//
// [Project 4 - Problem 1.2]: Report all documents of people who got 1 or 2 awards (lt 3) or
// have contribution in "FP"
//

// Treat a missing awards field as an empty array when counting awards.
print("--- Problem 1.2: Find people with 1 - 2 awards (lt 3) OR people with contributions in FP ---");
printjson(db.bios.find({
    $or: [
	    {
		    $expr: {
		        $let: {
		            // Count the number of awards, treats missing awards as an empty array
					vars: { awardCount: { $size: { $ifNull: ["$awards", []] } } },
		            // Don't include people with 0 awards via imputed empty awards[]
					in: {
		                $and: [
		                    { $gt: ["$$awardCount", 0] },
		                    { $lt: ["$$awardCount", 3] }
		                ]
		            }
		        }
		    }
		},
		    { contribs: "FP" }
	]
}).toArray());



//
// [Project 4 - Problem 1.3]: Insert a new field of type array called "comments" into the document of "Alex Chen", 
// storing the following comments: "He taught in 3 universities", "died from cancer", "lived in CA"
//

// Update first match only - only 1 Alex Chen in model
print("--- Problem 1.3: Updating the Alex Chen document with 3 comments ---");
db.bios.updateOne( 
    { name: { first: "Alex", last:  "Chen" }},
	{ $set: { comments: ["He taught in 3 universities", "died from cancer", "lived in CA"] } } 
);

// Verification: Return "Alex Chen" to verify comments
print("--- Problem 1.3 Verification: Return Alex Chen to verify comments ---");
printjson(db.bios.find({ name: { first: "Alex", last:  "Chen" }}));


//
// [Project 4 - Problem 1.4]: For each contribution X by Alex Chen, list the peoples' names (first and last) 
// who have contribution X
//

print("--- Problem 1.4: For each contribution X by Alex Chen, list the people's names who have contribution X." 
	+ "\n\tContributions sorted alphabetically. ---");
db.bios.aggregate([
    // STEP 1: Find Alex Chen's document
    {
        $match: {
            "name.first": "Alex",
            "name.last": "Chen"
        }
    },
    // STEP 2: Deconstruct Alex's contribs array
    {
        $unwind: "$contribs"
    },
    // STEP 3: Find all people who share each contribution
    {
        $lookup: {
            from: "bios",
            localField: "contribs",
            foreignField: "contribs",
            as: "People"
        }
    },
    // STEP 4: Deconstruct People array
    {
        $unwind: "$People"
    },
	// STEP 5: Group people by contribution X
	// Create People array for contribution, include isAlex flag
	{
    	$group: {
        	_id: "$contribs",
        	People: {
            	$push: {
                	first: "$People.name.first",
                	last: "$People.name.last",
                	isAlex: {
                    	$and: [
                        	{ $eq: ["$People.name.first", "Alex"] },
                        	{ $eq: ["$People.name.last", "Chen"] }
                    	]
                	}
            	}
        	}
    	}
	},
	// STEP 6: Sort People, putting Alex Chen first using
	// isAlex flag created earlier in pipeline
	{
    	$set: {
        	People: {
            	$sortArray: {
                	input: "$People",
                	sortBy: {
                    	isAlex: -1,
                    	last: 1,
                    	first: 1
                	}
            	}
        	}
    	}
	},
	// STEP 7: Remove temporary isAlex field
	// Create new People array without isAlex field
	{
    	$set: {
        	People: {
            	$map: {
                	input: "$People",
                	as: "person",
                	in: {
                    	first: "$$person.first",
                    	last: "$$person.last"
                	}
            	}
        	}
    	}
	},
  	// STEP 8: MongoDB kept displaying People before Contribution!
  	// Explicitly enforce final format using replaceWith vs project
    {
        $replaceWith: {
            $arrayToObject: [
             	[
                	{ k: "Contribution", v: "$_id" },
                	{ k: "People", v: "$People" }
            	]
        	]
    	}
	},
 	// STEP 9: Sort contributions alphabetically
 	{
      	$sort: {
            Contribution: 1
       	}
    }
	// Ensure each People element appears consistently on single line
	]).forEach(doc => {
    	print(JSON.stringify(doc, null, 2)
        	.replace(/"first": "([^"]+)",\n\s+"last": "([^"]+)"/g,
                 '"first": "$1", "last": "$2"'))
});


//
// [Project 4 - Problem 1.5]: Report the distinct organizations that gave awards.
//
//

print("--- Problem 1.5: Report the distinct organizations that gave awards ---");
// Get distinct org values, trim whitespace, then sort
printjson(db.bios.distinct("awards.by").map(org => org.trim()).sort());