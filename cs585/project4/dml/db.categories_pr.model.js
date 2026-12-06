	
printjson(
    db.categories.drop()
);

// Insert Parent-Referencing Model collection
printjson(db.categories.insertMany( [
	{_id: "MongoDB", parent: "Databases" },
	{_id: "dbm", parent: "Databases" },
	{_id: "Databases", parent: "Programming" },
	{_id: "Languages", parent: "Programming" },
	{_id: "Programming", parent: "Books" },
	{_id: "Books", parent: null }
]));