-- An empty database as the platform makes it for a service (infra/compose/tools/provision.py). Variables: name, password.
\set db :name _db
\set migrate :name _migrate
\set app :name _app
\set relay :name _relay
SET client_min_messages = warning;
DROP DATABASE IF EXISTS :"db" WITH (FORCE);
DROP ROLE IF EXISTS :"migrate", :"app", :"relay";
CREATE ROLE :"migrate" LOGIN PASSWORD :'password';
CREATE ROLE :"app" LOGIN PASSWORD :'password';
CREATE ROLE :"relay" LOGIN PASSWORD :'password';
CREATE DATABASE :"db" OWNER :"migrate";
REVOKE CONNECT ON DATABASE :"db" FROM PUBLIC;
GRANT CONNECT ON DATABASE :"db" TO :"app";
\connect :"db"
-- The worst case for the outbox: the app role gets everything by default.
ALTER DEFAULT PRIVILEGES FOR ROLE :"migrate" GRANT ALL ON TABLES TO :"app";
