-- One row per minute, page and bot flag. The primary key is what makes the upsert safe to repeat.
create table if not exists page_edits (
    window_start timestamptz not null,
    wiki         text        not null,
    project      text        not null,
    language     text,
    title        text        not null,
    is_bot       boolean     not null,
    edits        bigint      not null,
    primary key (window_start, wiki, title, is_bot)
);
