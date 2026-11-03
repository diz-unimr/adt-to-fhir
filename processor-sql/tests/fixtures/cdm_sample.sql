-- ===== PATIENT =====
-- 888888: Beispiel aus der ODS-Datei (vollständig befüllt)
INSERT INTO patient (pid, neue_pid, name, name_prefix, name_suffix, geburtsname, vorname, titel,
                     geschlecht, gebdat, familienstand, strasse, haus_nr, plz, ort, todeszeitpunkt, verstorben)
VALUES ('888888', '55555555', 'NachName', 'zu', 'Prinz', 'Geburtsname', 'Max Peter', 'Dipl.Ing.',
        'M', '1964-08-15', 'verheiratet', 'Musterstrasse', '1', '33333', 'Musterstadt', NULL, 'N');
-- 666666: nur die PID, alles andere NULL
INSERT INTO patient (pid)
VALUES ('666666');
-- 777777: ungültiger Geschlechts-Code -> muss einen typisierten Fehler liefern
INSERT INTO patient (pid, geschlecht)
VALUES ('777777', 'Q');
-- 999999: verstorben im Sommer (Offset +02:00), deutscher Geschlechts-Code, HL7-Familienstand
INSERT INTO patient (pid, name, geschlecht, familienstand, verstorben, todeszeitpunkt)
VALUES ('999999', 'Muster', 'W', 'S', 'J', '2006-07-01 12:30');

-- ===== FALL =====
-- Neugeborenes mit Messwerten, Mutter-Verweis, Versicherungsnummer
INSERT INTO fall (fallnr, pid, aufndat, entldat, aufnahmegrund, neugeborenes, fehlgeburt, entbindungsart,
                  totgeburt, groesse, gewicht, vitalstatus, versnr, aufnameanlass, entlassart, pat_status,
                  fallnr_mutter)
VALUES ('12334566', '888888', '2006-01-01 12:30', '2006-01-13 12:47', '0101', 'J', 'N', 'Normal',
        'L', 53, 3650, 'Gesundes Neugeborenes', 'X000001000', 'R', '19', 'I', '222222222');
-- zweiter Fall desselben Patienten mit anderer Versichertennummer (-> 2 Versicherungen)
INSERT INTO fall (fallnr, pid, aufndat, versnr, pat_status)
VALUES ('12334567', '888888', '2006-02-01 10:00', 'Y000002000', 'O');
-- Fall ohne jegliche optionale Angaben (Fallback bed_status aus fall.pat_status, Sommerzeit)
INSERT INTO fall (fallnr, pid, aufndat, pat_status)
VALUES ('555', '666666', '2006-03-26 12:00', 'O');
-- Verstorbener Patient: is_alive = false, Versichertennummer ohne KVNR-Format
INSERT INTO fall (fallnr, pid, aufndat, verstorben_am, versnr, pat_status)
VALUES ('556', '999999', '2006-06-30 08:00', '2006-07-01 12:30', '12345', 'I');
-- Aufnahme in der Sommerzeit-Lücke (02:30 am 26.03.2006 existiert nicht)
INSERT INTO fall (fallnr, pid, aufndat, pat_status)
VALUES ('557', '666666', '2006-03-26 02:30', 'I');
-- negative Größe -> muss einen typisierten Fehler liefern
INSERT INTO fall (fallnr, pid, aufndat, groesse, pat_status)
VALUES ('558', '666666', '2006-02-02 10:00', -5, 'I');

-- ===== FALL_BESUCHE (ambulant) =====
INSERT INTO fall_besuche (fallnr, bewegungs_id, tag, pat_status, oebenekurz, fachabt, arztkurz, fachabteilung)
VALUES ('12334566', '12312312', '2006-01-01 01:30', 'I', 'GEBPOLAMB', 'GEB', '23452XXXX', '2500');

-- ===== FALL_BEWEGUNG (stationär) =====
INSERT INTO fall_bewegung (fallnr, bewegungs_id, beginn, ende, pat_status, fachabt, station, raum, bett, einweiser,
                           intensiv)
VALUES ('12334566', '34433434', '2006-01-01 12:30', '2006-01-01 12:36', 'I', 'GYN', 'GEBSTKREIS', 'GEB K9', '2',
        '21341XXXX', false);
-- nur Pflichtspalten (pat_status fehlt -> Fallback auf fall.pat_status)
INSERT INTO fall_bewegung (fallnr, bewegungs_id, beginn)
VALUES ('555', '1', '2006-03-26 12:00');
-- Intensivstation, nur Station gesetzt
INSERT INTO fall_bewegung (fallnr, bewegungs_id, beginn, ende, pat_status, fachabt, station, intensiv)
VALUES ('556', '7', '2006-06-30 08:00', '2006-07-01 12:30', 'I', 'INT', 'ITS1', true);
-- verwaiste Bewegung: Fall 404 existiert nicht -> MissingParent
INSERT INTO fall_bewegung (fallnr, bewegungs_id, beginn, pat_status)
VALUES ('404', '1', '2006-01-01 00:00', 'I');
-- Fall 557 hat eine nicht existierende Aufnahmezeit -> NonexistentLocalTime
INSERT INTO fall_bewegung (fallnr, bewegungs_id, beginn, pat_status)
VALUES ('557', '1', '2006-03-26 12:00', 'I');