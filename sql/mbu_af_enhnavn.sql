/*
    Tilføjer ENHNAVN (enhedens kaldenavn) til rpa.MBU_AF. Robotten bruger
    kolonnen som AF'ens tildelingsgruppe i ServiceNow
    (helpers/proces_helpers.py: AF_RECEIVER_FIELDS).
    Kan køres flere gange; kolonnen oprettes kun, hvis den ikke findes.
*/

IF COL_LENGTH(N'[rpa].[MBU_AF]', N'ENHNAVN') IS NULL
BEGIN
    ALTER TABLE [rpa].[MBU_AF]
        ADD [ENHNAVN] nvarchar(75) NULL;
END;
GO
