CREATE KEYSPACE IF NOT EXISTS numol_users
WITH replication = {'class': 'SimpleStrategy', 'replication_factor' : 1};

USE numol_users;

CREATE TABLE IF NOT EXISTS users (
    email text PRIMARY KEY,
    name text,
    created_at timestamp
);
