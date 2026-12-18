try {
  const status = rs.status();
  if (status.ok === 1) {
    print("Replica set rs0 already initialized.");
  }
} catch (err) {
  print("Initializing replica set rs0...");
  rs.initiate({
    _id: "rs0",
    members: [
      { _id: 0, host: "mongo1:27017", priority: 2 },
      { _id: 1, host: "mongo2:27017", priority: 1 },
      { _id: 2, host: "mongo3:27017", priority: 1 }
    ]
  });
  print("Replica set rs0 initiated successfully.");
}
