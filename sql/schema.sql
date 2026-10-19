--============================================================
-- ADZUNA JOB MARKET PIPELINE
-- PostgreSQL Database Schema
--
-- Purpose:
-- Store cleaned job advertisement in a relational structure
-- suitable for job market analysis.
--
--============================================================


-- 1. COMPANY DIMENSION
-- Stores unique company names.
-- PostgreSQL generates company_id automatically.

CREATE TABLE IF NOT EXISTS dim_company (
    company_id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    company_name TEXT NOT NULL UNIQUE
);


-- 2. LOCATION DIMENSION
-- Stores unique locations within each country.

CREATE TABLE IF NOT EXISTS dim_location (
    location_id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    country_code TEXT NOT NULL,
    location_name TEXT NOT NULL,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    location_area TEXT[],

    UNIQUE (country_code, location_name)
);


-- 3. DATE DIMENSION
-- Uses YYYYMMDD as the primary key.
-- Example: 20261016 represents 16 October 2026.

CREATE TABLE IF NOT EXISTS dim_date (
    date_key INTEGER PRIMARY KEY,
    full_date DATE NOT NULL UNIQUE,
    year INTEGER NOT NULL,
    quarter INTEGER NOT NULL,
    month INTEGER NOT NULL,
    day INTEGER NOT NULL,
    day_of_week TEXT NOT NULL
);


-- 4. JOB FACT TABLE
-- Stores individual job advertisements.
--
-- A job is identified by its country and Adzuna job ID.
-- company_id and location_id are resolved by the loader.
-- They may be NULL when company or location is missing.

CREATE TABLE IF NOT EXISTS fact_jobs (
    country_code TEXT NOT NULL,
    job_id TEXT NOT NULL,

    company_id INTEGER REFERENCES dim_company(company_id),
    location_id INTEGER REFERENCES dim_location(location_id),
    date_key INTEGER NOT NULL REFERENCES dim_date(date_key),

    title TEXT NOT NULL,
    description TEXT,

    category_label TEXT,
    category_tag TEXT,

    salary_min NUMERIC,
    salary_max NUMERIC,
    salary_is_predicted BOOLEAN,

    contract_type TEXT,
    contract_time TEXT,

    redirect_url TEXT,
    adref TEXT,

    created_at TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL,

    PRIMARY KEY (country_code, job_id),

    --Salary values cannot be negative.
    CHECK (salary_min IS NULL OR salary_min >= 0),
    CHECK (salary_max IS NULL OR salary_max >= 0),

    -- When both salaries exist, minimum cannot exceed maximum.
    CHECK (
        salary_min IS NULL
        OR salary_max IS NULL
        OR salary_min <= salary_max
    )
);


-- 5. JOB SEARCH MATCHES
-- Records the search roles through which a job was found.
-- 
-- One job may appear in multiple searches.
-- Example: the same advertisement may appear under 
-- both "data engineer" and "python developer".

CREATE TABLE IF NOT EXISTS job_search_matches (
    country_code TEXT NOT NULL,
    job_id TEXT NOT NULL,
    search_role TEXT NOT NULL,

    PRIMARY KEY (country_code, job_id, search_role),

    -- Every search match must reference an existing job.
    FOREIGN KEY (country_code, job_id) REFERENCES fact_jobs(country_code, job_id)
);