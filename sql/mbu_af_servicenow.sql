/*
    AF-opslag til notifikationer.

    rpa.MBU_AF_ServiceNow   oversætter AF'ens mailadresse til AF'ens
                            tildelingsgruppe i ServiceNow.
    rpa.v_MBU_AF_ServiceNow viser pr. enhed (LOSID) AF'ens mailadresse og
                            ServiceNow-gruppe. Robotten slår AF op her
                            (helpers/proces_helpers.py: af_losid).

    Kør i RPA-databasen; først i dev, derefter i prod.
*/

-- Oversættelse fra AF-mail til ServiceNow-gruppe
CREATE TABLE [rpa].[MBU_AF_ServiceNow] (
    [emailAF]    nvarchar(75)  NOT NULL,
    [snowAF]     nvarchar(255) NOT NULL,
    [changed_at] datetime2(0)  NOT NULL
        CONSTRAINT [DF_MBU_AF_ServiceNow_changed_at] DEFAULT (SYSDATETIME()),
    CONSTRAINT [PK_MBU_AF_ServiceNow] PRIMARY KEY ([emailAF])
);
GO

-- Opslag pr. enhed. LEFT JOIN, så enheder uden ServiceNow-gruppe stadig har
-- deres mailadresse; AF_snow_group er da NULL.
CREATE VIEW [rpa].[v_MBU_AF_ServiceNow]
AS
SELECT
    af.[losidEnhed] AS [LOSID],
    af.[emailAF]    AS [AF_email],
    sn.[snowAF]     AS [AF_snow_group]
FROM [rpa].[MBU_AF] AS af
LEFT JOIN [rpa].[MBU_AF_ServiceNow] AS sn
    ON sn.[emailAF] = af.[emailAF];
GO


/* ---------------------------------------------------------------------------
   Hjælpeforespørgsler
--------------------------------------------------------------------------- */

-- AF-mailadresser, der endnu ikke har en ServiceNow-gruppe
SELECT DISTINCT af.[emailAF]
FROM [rpa].[MBU_AF] AS af
LEFT JOIN [rpa].[MBU_AF_ServiceNow] AS sn
    ON sn.[emailAF] = af.[emailAF]
WHERE sn.[emailAF] IS NULL
  AND af.[emailAF] IS NOT NULL
ORDER BY af.[emailAF];

-- Udfyld oversættelsen (én række pr. AF)
-- INSERT INTO [rpa].[MBU_AF_ServiceNow] ([emailAF], [snowAF]) VALUES
--     (N'af-eksempel@aarhus.dk', N'<AF-gruppens navn i ServiceNow>');
