-- Run once as a superuser: creates the pipeline user, the warehouse and the simulated CRM database.
-- (docker-compose runs this automatically on first start.)
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'retail') THEN
    CREATE ROLE retail LOGIN CREATEDB PASSWORD 'retail_pw';
  END IF;
END $$;
SELECT 'CREATE DATABASE retail_dw OWNER retail' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'retail_dw')\gexec
SELECT 'CREATE DATABASE crm_source OWNER retail' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'crm_source')\gexec
SELECT 'CREATE DATABASE airflow OWNER retail' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow')\gexec
