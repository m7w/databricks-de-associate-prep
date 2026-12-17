CREATE TEMPORARY VIEW contacts_validated
AS
SELECT
    id AS customer_id,
    concat_ws(' ', firstName, lastName) AS full_name,
    firstName AS first_name,
    lastName AS last_name,
    email,
    phone,
    mailingCountryCode AS country_code,
    concat_ws(' ', mailingState, mailingCity, mailingStreet) AS address,
    customer_tier__c AS customer_tier,
    'salesforce' AS source,
    CASE WHEN coalesce(isDeleted, false) THEN 'DELETE' ELSE 'UPSERT' END AS operation,
    systemModstamp AS process_date,
    coalesce(phone RLIKE '^\\+[1-9][0-9]{0,2}-[0-9-]{6,15}$', false)
        AS is_valid_phone
FROM STREAM sf_contact WITH (readChangeFeed=true)
WHERE _change_type IN ('insert', 'update_postimage', 'delete');

CREATE TEMPORARY VIEW contacts_clean (
    CONSTRAINT valid_contact_phone
    EXPECT (operation = 'DELETE' OR is_valid_phone)
    ON VIOLATION DROP ROW
)
AS
SELECT *
FROM STREAM contacts_validated;
