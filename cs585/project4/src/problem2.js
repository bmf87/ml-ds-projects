// 
// CS585 Project 4 - Problem 2 - Aggregation Operations on the bios Collection
// by: Brett Favro
// 
// Setup to run from mongosh - run via
// test>load("/home/cs585/shared_folder/project4/src/problem2.js");
//


//
// [Project 4 - Problem 2.1]: Aggregation query that groups by the award name, i.e. 
// the award field inside the "awards" array and reports the count of each award.
//

print("--- Problem 2.1: Aggregation query that groups by award name and reports counts.\n\tDESC order by AwardCount to show top awards first. ---");
printjson(db.bios.aggregate([
    {
        // STEP 1: Flatten awards array so each award becomes separate doc
        $unwind: "$awards"
    },
    {
        // STEP 2: Group docs by award name
	        //  Assign award as grouping key (_id)
	        // Count each occurrence via static 1
        $group: {
            _id: "$awards.award",
            count: { $sum: 1 }
        }
    },
	   {
	       // STEP 3: Simple Projection to rename columns   
	       $project: {
	            _id: 0,
		 		Award: "$_id",
		 		AwardCount: "$count"
	        }
	    },
	    {
        // STEP 4: Sort by award count DESC
	        $sort: { AwardCount: -1 }
    }
]));


//
// [Project 4 - Problem 2.2]: Aggregation query that groups by the birth year, i.e. 
// the year within the birth field and reports an array of _ids for each birth year
//

print("--- Problem 2.2: Aggregation query that groups by birth year and reports _id arrays for each year." +
	"\n\tASC order by BirthYear. ---");
printjson(db.bios.aggregate([
	    {
	        // STEP 1: Extract birth year from `birth` date
	       // Added $ifNull to deal with _id: 10 
	        $project: {
	            birthYear: {
		     		$ifNull: [
		          		{ $year: "$birth" },
		           		"No BirthDate"
		     		]
				},
	           	_id: 1
	        }
	    },
	    {
	        // STEP 2: Group documents by birth year
	        $group: {
	            _id: "$birthYear",
	            people: { $push: "$_id" }
	        }
	    },
	    {
	        // STEP 3: Rename fields for readability
	        $project: {
	            _id: 0,
	            BirthYear: "$_id",
	            People: "$people"
	        }
	    },
	    {
	        // STEP 4: Sort by birth year ASC
	        $sort: { BirthYear: 1 }
	    }
]));


//
// [Project 4 - Problem 2.3]: Aggregation query that groups by the award's year, which is found inside 
// the award's array, and for each year, report the count of people who received awards in this year.
//

print("--- Problem 2.3: Aggregation query that groups by award year and reports counts.\n\tASC order by AwardYear. ---");
printjson(db.bios.aggregate([
	    {
	       // STEP 1: Expand `awards` array, each
	       // becomes its own document in the pipeline
	        $unwind: "$awards"
	    },
	    {
	        // STEP 2: Group by award year and count recipients
	        $group: {
	            _id: "$awards.year",
	            count: { $sum: 1 }
	        }
	    },
	    {
	        // STEP 3: Rename fields for readability
	        $project: {
	            _id: 0,
	            AwardYear: "$_id",
	            AwardCount: "$count"
	        }
	    },
	    {
	        // STEP 4: Sort by award year ASC
	        $sort: { AwardYear: 1 }
	    }
]));