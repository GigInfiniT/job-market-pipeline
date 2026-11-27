-- 1. Job distribution by country and search role
-- Counts distinct jobs matching each search role in each country.

SELECT
    f.country_code,
    m.search_role,
    COUNT(DISTINCT f.job_id) AS total_jobs
FROM fact_jobs AS f
JOIN job_search_matches AS m
    ON f.country_code = m.country_code
    AND f.job_id = m.job_id
GROUP BY
    f.country_code,
    m.search_role
ORDER BY
    f.country_code,
    total_jobs DESC;

-- 2. Top 10 companies by number of job postings

SELECT
    c.company_name,
    COUNT(DISTINCT (f.country_code, f.job_id)) AS total_jobs
FROM fact_jobs AS f
JOIN dim_company AS c
    ON f.company_id = c.company_id
GROUP BY
    c.company_id,
    c.company_name
ORDER BY
    total_jobs DESC
LIMIT 10;

-- 3. Total unique job postings by country

SELECT
    country_code,
    COUNT(DISTINCT job_id) AS total_jobs
FROM fact_jobs
GROUP BY
    country_code
ORDER BY
    total_jobs DESC;

-- 4. Job postings by contract type and country

SELECT
    country_code,
    contract_type,
    COUNT(*) AS total_jobs
FROM fact_jobs
GROUP BY
    country_code,
    contract_type
ORDER BY
    country_code,
    total_jobs DESC;

-- 5. Completeness of contract type data by country

SELECT
    country_code,
    COUNT(*) AS total_jobs,
    COUNT(contract_type) AS jobs_with_contract_type,
    COUNT(*) - COUNT(contract_type) AS missing_contract_type,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE contract_type IS NULL)
        / COUNT(*),
        2
    ) AS missing_percentage
FROM fact_jobs
GROUP BY country_code
ORDER BY country_code;
