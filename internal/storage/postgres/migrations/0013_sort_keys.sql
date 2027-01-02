-- 0013_sort_keys.sql: Language-aware readable series title_sort, nullable internal
-- reading_kana and book-level volumes.title_sort override, and private deterministic
-- decimal-aware bytewise sort keys (M2-T17.1, ADR-0007).
-- Forward-only additive migration; never alters accepted migrations or emits events.

ALTER TABLE series
    ADD COLUMN reading_kana   TEXT,
    ADD COLUMN title_key      BYTEA NOT NULL DEFAULT ''::bytea,
    ADD COLUMN title_sort_key BYTEA NOT NULL DEFAULT ''::bytea;

ALTER TABLE volumes
    ADD COLUMN title_sort     TEXT,
    ADD COLUMN title_key      BYTEA NOT NULL DEFAULT ''::bytea,
    ADD COLUMN title_sort_key BYTEA NOT NULL DEFAULT ''::bytea;

-- Normalize readable sort text identically to Go sortkey.NormalizeReadableSortText:
-- NFC -> Unicode casefold (pg_unicode_fast, collation-independent) -> NFC, collapsing
-- all 25 Go unicode.IsSpace code points to single ASCII spaces and trimming.
CREATE OR REPLACE FUNCTION tobiten_normalize_sort_text(input TEXT)
RETURNS TEXT AS $$
DECLARE
    v_ws_re CONSTANT TEXT := E'[ \t\n\v\f\r\u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]+';
    v_norm  TEXT;
BEGIN
    IF input IS NULL THEN
        RETURN '';
    END IF;
    v_norm := btrim(regexp_replace(input, v_ws_re, ' ', 'g'), ' ');
    IF v_norm = '' THEN
        RETURN '';
    END IF;
    v_norm := normalize(casefold(normalize(v_norm, NFC) COLLATE "pg_unicode_fast"), NFC);
    RETURN btrim(regexp_replace(v_norm, v_ws_re, ' ', 'g'), ' ');
END;
$$ LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE;

-- Extract canonical primary language subtag identically to Go sortkey.PrimaryLanguageSubtag.
CREATE OR REPLACE FUNCTION tobiten_primary_language(lang TEXT)
RETURNS TEXT AS $$
DECLARE
    v_ws_chars CONSTANT TEXT := E' \t\n\v\f\r\u0085\u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000';
    v_trimmed  TEXT;
    v_lower    TEXT;
    v_subtag   TEXT;
BEGIN
    v_trimmed := btrim(COALESCE(lang, ''), v_ws_chars);
    IF v_trimmed = '' THEN
        RETURN '';
    END IF;
    v_lower := lower(v_trimmed COLLATE "C");
    v_subtag := split_part(split_part(v_lower, '-', 1), '_', 1);
    CASE v_subtag
        WHEN 'en', 'eng' THEN RETURN 'en';
        WHEN 'de', 'deu', 'ger' THEN RETURN 'de';
        WHEN 'fr', 'fra', 'fre' THEN RETURN 'fr';
        WHEN 'ja', 'jpn' THEN RETURN 'ja';
        ELSE RETURN '';
    END CASE;
END;
$$ LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE;

-- Compute readable series title_sort identically to Go sortkey.SeriesTitleSort.
CREATE OR REPLACE FUNCTION tobiten_series_title_sort(
    p_title          TEXT,
    p_lang           TEXT,
    p_reading_kana   TEXT,
    p_romaji_title   TEXT,
    p_original_title TEXT
)
RETURNS TEXT AS $$
DECLARE
    v_ws_chars CONSTANT TEXT := E' \t\n\v\f\r\u0085\u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000';
    v_lang     TEXT;
    v_lang_raw TEXT;
    v_kana     TEXT;
    v_selected TEXT;
    v_prefix   TEXT;
    v_rest     TEXT;
    v_prefixes TEXT[];
BEGIN
    v_lang := tobiten_primary_language(p_lang);
    v_lang_raw := btrim(COALESCE(p_lang, ''), v_ws_chars);
    v_kana := tobiten_normalize_sort_text(p_reading_kana);

    IF v_lang = 'ja' THEN
        IF v_kana <> '' THEN
            v_selected := v_kana;
        ELSE
            v_selected := tobiten_normalize_sort_text(p_romaji_title);
            IF v_selected = '' THEN
                v_selected := tobiten_normalize_sort_text(p_original_title);
            END IF;
            IF v_selected = '' THEN
                v_selected := tobiten_normalize_sort_text(p_title);
            END IF;
        END IF;
    ELSIF v_lang_raw = '' AND v_kana <> '' THEN
        v_selected := v_kana;
    ELSE
        v_selected := tobiten_normalize_sort_text(p_title);
    END IF;

    IF v_selected = '' THEN
        RETURN '';
    END IF;

    IF v_lang = 'fr' THEN
        FOREACH v_prefix IN ARRAY ARRAY['l''', U&'l\2019'] LOOP
            IF starts_with(v_selected, v_prefix) THEN
                v_rest := ltrim(substr(v_selected, char_length(v_prefix) + 1), ' ');
                IF v_rest <> '' THEN
                    RETURN v_rest;
                END IF;
                RETURN v_selected;
            END IF;
        END LOOP;
        v_prefixes := ARRAY['le ', 'la ', 'les ', 'un ', 'une '];
    ELSIF v_lang = 'en' THEN
        v_prefixes := ARRAY['the ', 'a ', 'an '];
    ELSIF v_lang = 'de' THEN
        v_prefixes := ARRAY['der ', 'die ', 'das ', 'ein ', 'eine '];
    ELSE
        RETURN v_selected;
    END IF;

    FOREACH v_prefix IN ARRAY v_prefixes LOOP
        IF starts_with(v_selected, v_prefix) THEN
            v_rest := substr(v_selected, char_length(v_prefix) + 1);
            IF v_rest <> '' THEN
                RETURN v_rest;
            END IF;
            RETURN v_selected;
        END IF;
    END LOOP;

    RETURN v_selected;
END;
$$ LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE;

-- Compute deterministic, collation-independent, decimal-aware bytewise sort key
-- identically to Go sortkey.NaturalKey.
CREATE OR REPLACE FUNCTION tobiten_natural_sort_key(input TEXT)
RETURNS BYTEA AS $$
DECLARE
    v_norm        TEXT;
    v_raw         BYTEA;
    v_n           INT;
    v_i           INT := 0;
    v_b           INT;
    v_run_end     INT;
    v_int_start   INT;
    v_int_end     INT;
    v_frac_start  INT;
    v_frac_end    INT;
    v_frac_canon  INT;
    v_next        INT;
    v_len         INT;
    v_rem         INT;
    v_rem64       BIGINT;
    v_b0          INT;
    v_b1          INT;
    v_b2          INT;
    v_b3          INT;
    v_out         BYTEA := ''::bytea;
BEGIN
    v_norm := tobiten_normalize_sort_text(input);
    IF v_norm = '' THEN
        RETURN ''::bytea;
    END IF;

    v_raw := convert_to(v_norm, 'UTF8');
    v_n := octet_length(v_raw);

    WHILE v_i < v_n LOOP
        v_b := get_byte(v_raw, v_i);
        IF v_b < 48 OR v_b > 57 THEN
            v_run_end := v_i + 1;
            WHILE v_run_end < v_n LOOP
                v_b := get_byte(v_raw, v_run_end);
                EXIT WHEN v_b >= 48 AND v_b <= 57;
                v_run_end := v_run_end + 1;
            END LOOP;
            v_out := v_out || substr(v_raw, v_i + 1, v_run_end - v_i);
            v_i := v_run_end;
        ELSE
            v_int_end := v_i;
            WHILE v_int_end < v_n LOOP
                v_b := get_byte(v_raw, v_int_end);
                EXIT WHEN v_b < 48 OR v_b > 57;
                v_int_end := v_int_end + 1;
            END LOOP;

            v_frac_start := 0;
            v_frac_canon := 0;
            v_next := v_int_end;
            IF v_int_end + 1 < v_n
                AND get_byte(v_raw, v_int_end) = 46
                AND get_byte(v_raw, v_int_end + 1) BETWEEN 48 AND 57
            THEN
                v_frac_start := v_int_end + 1;
                v_frac_end := v_frac_start;
                WHILE v_frac_end < v_n LOOP
                    v_b := get_byte(v_raw, v_frac_end);
                    EXIT WHEN v_b < 48 OR v_b > 57;
                    v_frac_end := v_frac_end + 1;
                END LOOP;
                v_frac_canon := v_frac_end;
                WHILE v_frac_canon > v_frac_start AND get_byte(v_raw, v_frac_canon - 1) = 48 LOOP
                    v_frac_canon := v_frac_canon - 1;
                END LOOP;
                v_next := v_frac_end;
            END IF;

            v_int_start := v_i;
            WHILE v_int_start < v_int_end AND get_byte(v_raw, v_int_start) = 48 LOOP
                v_int_start := v_int_start + 1;
            END LOOP;
            v_len := v_int_end - v_int_start;

            v_out := v_out || '\x30'::bytea;
            IF v_len <= 200 THEN
                v_out := v_out || set_byte('\x00'::bytea, 0, 16 + v_len);
            ELSIF v_len <= 62700 THEN
                v_rem := v_len - 201;
                v_out := v_out
                    || '\xd9'::bytea
                    || set_byte('\x00'::bytea, 0, 1 + (v_rem / 250))
                    || set_byte('\x00'::bytea, 0, 1 + (v_rem % 250));
            ELSE
                v_rem64 := v_len::bigint - 62701;
                v_b3 := (1 + (v_rem64 % 250))::int;
                v_rem64 := v_rem64 / 250;
                v_b2 := (1 + (v_rem64 % 250))::int;
                v_rem64 := v_rem64 / 250;
                v_b1 := (1 + (v_rem64 % 250))::int;
                v_rem64 := v_rem64 / 250;
                v_b0 := (1 + (v_rem64 % 250))::int;
                v_out := v_out
                    || '\xda'::bytea
                    || set_byte('\x00'::bytea, 0, v_b0)
                    || set_byte('\x00'::bytea, 0, v_b1)
                    || set_byte('\x00'::bytea, 0, v_b2)
                    || set_byte('\x00'::bytea, 0, v_b3);
            END IF;

            IF v_len > 0 THEN
                v_out := v_out || substr(v_raw, v_int_start + 1, v_len);
            END IF;
            IF v_frac_canon > v_frac_start THEN
                v_out := v_out || substr(v_raw, v_frac_start + 1, v_frac_canon - v_frac_start);
            END IF;
            v_out := v_out || '\x01'::bytea;

            v_i := v_next;
        END IF;
    END LOOP;

    RETURN v_out || '\x00'::bytea || v_raw;
END;
$$ LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE;

-- Backfill existing series rows without altering updated_at, created_at, locks,
-- resolver keys, or emitting events.
UPDATE series
SET title_sort = CASE
        WHEN ((COALESCE(locked_fields, '{}'::jsonb) @> '{"title_sort": true}'::jsonb)
              OR (COALESCE(locked_fields, '{}'::jsonb) @> '{"*": true}'::jsonb))
             AND btrim(title_sort, E' \t\n\v\f\r\u0085\u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000') <> ''
            THEN title_sort
        ELSE COALESCE(NULLIF(tobiten_series_title_sort(title, language, reading_kana, romaji_title, original_title), ''), title)
    END,
    title_key = tobiten_natural_sort_key(title),
    title_sort_key = tobiten_natural_sort_key(
        CASE
            WHEN ((COALESCE(locked_fields, '{}'::jsonb) @> '{"title_sort": true}'::jsonb)
                  OR (COALESCE(locked_fields, '{}'::jsonb) @> '{"*": true}'::jsonb))
                 AND btrim(title_sort, E' \t\n\v\f\r\u0085\u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000') <> ''
                THEN title_sort
            ELSE COALESCE(NULLIF(tobiten_series_title_sort(title, language, reading_kana, romaji_title, original_title), ''), title)
        END
    );

-- Backfill existing volume rows without altering updated_at or created_at.
UPDATE volumes
SET title_key = tobiten_natural_sort_key(COALESCE(title, '')),
    title_sort_key = CASE
        WHEN title_sort IS NOT NULL AND tobiten_normalize_sort_text(title_sort) <> ''
            THEN tobiten_natural_sort_key(title_sort)
        ELSE tobiten_natural_sort_key(COALESCE(title, ''))
    END;

-- Keep series sort text and private keys canonical on every insert or sort-relevant update,
-- including direct SQL writes, while skipping no-op updated_at bumps used by integrity triggers.
CREATE OR REPLACE FUNCTION trg_series_compute_sort_keys()
RETURNS TRIGGER AS $$
DECLARE
    v_ws_chars CONSTANT TEXT := E' \t\n\v\f\r\u0085\u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000';
    v_locked   BOOLEAN;
    v_derived  TEXT;
BEGIN
    v_locked := (COALESCE(NEW.locked_fields, '{}'::jsonb) @> '{"title_sort": true}'::jsonb)
        OR (COALESCE(NEW.locked_fields, '{}'::jsonb) @> '{"*": true}'::jsonb);

    IF NOT (v_locked AND NEW.title_sort IS NOT NULL AND btrim(NEW.title_sort, v_ws_chars) <> '') THEN
        v_derived := tobiten_series_title_sort(NEW.title, NEW.language, NEW.reading_kana, NEW.romaji_title, NEW.original_title);
        IF v_derived = '' THEN
            NEW.title_sort := NEW.title;
        ELSE
            NEW.title_sort := v_derived;
        END IF;
    END IF;

    NEW.title_key := tobiten_natural_sort_key(NEW.title);
    NEW.title_sort_key := tobiten_natural_sort_key(NEW.title_sort);
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_series_sort_keys
    BEFORE INSERT OR UPDATE OF title, title_sort, language, reading_kana, romaji_title, original_title, locked_fields, title_key, title_sort_key ON series
    FOR EACH ROW
    EXECUTE FUNCTION trg_series_compute_sort_keys();

-- Keep volume raw/effective private keys canonical on every insert or sort-relevant update,
-- skipping no-op updated_at bumps used by integrity triggers.
CREATE OR REPLACE FUNCTION trg_volumes_compute_sort_keys()
RETURNS TRIGGER AS $$
BEGIN
    NEW.title_key := tobiten_natural_sort_key(COALESCE(NEW.title, ''));
    IF NEW.title_sort IS NOT NULL AND tobiten_normalize_sort_text(NEW.title_sort) <> '' THEN
        NEW.title_sort_key := tobiten_natural_sort_key(NEW.title_sort);
    ELSE
        NEW.title_sort_key := NEW.title_key;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_volumes_sort_keys
    BEFORE INSERT OR UPDATE OF title, title_sort, title_key, title_sort_key ON volumes
    FOR EACH ROW
    EXECUTE FUNCTION trg_volumes_compute_sort_keys();

-- Index bounded 1024-byte prefixes so arbitrarily long, poorly compressible
-- titles/overrides never exceed PostgreSQL's B-tree tuple limit (8191-byte page),
-- while the full BYTEA columns retain exact deterministic ordering.
CREATE INDEX idx_series_title_sort_key ON series ((substring(title_sort_key FROM 1 FOR 1024)), id);
CREATE INDEX idx_series_title_key ON series ((substring(title_key FROM 1 FOR 1024)), id);
CREATE INDEX idx_volumes_title_key ON volumes ((substring(title_key FROM 1 FOR 1024)), id);
CREATE INDEX idx_volumes_title_sort_key ON volumes ((substring(title_sort_key FROM 1 FOR 1024)), id);
