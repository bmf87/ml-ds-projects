printjson(
    db.categories2.drop()
);


// Insert Child-Referencing Model collection
printjson(db.categories2.insertMany( [
	{_id: "MongoDB", children: [] },
	{_id: "dbm", children: [] },
	{_id: "Databases", children:  [ "MongoDB", "dbm" ] },
	{_id: "Languages", children: [] },
	{_id: "Programming", children: [ "Languages", "Databases" ] },
	{_id: "Books", children: [ "Programming" ] }
]));