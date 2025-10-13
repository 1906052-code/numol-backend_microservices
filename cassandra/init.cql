CREATE KEYSPACE IF NOT EXISTS numol_users
WITH replication = {'class': 'SimpleStrategy', 'replication_factor' : 1};

USE numol_users;

CREATE TABLE IF NOT EXISTS users (
    email text PRIMARY KEY,
    name text,
    created_at timestamp
);


-- 4. Create the Projects Table if it does not already exist.
-- The Primary Key (owner_id, project_name) is defined to allow efficient,
-- unfiltered lookups to ensure project names are unique per user.
CREATE TABLE IF NOT EXISTS projects (
    project_id uuid,
    owner_id text,
    project_name text,
    project_description text,
    status text,
    created_at timestamp,
    updated_at timestamp,
    PRIMARY KEY (owner_id, project_name) 
);
