-- GitHub Data Model: Initial Schema
-- Idempotent: safe to run multiple times

-- ─── Users ───────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS users (
    id            BIGINT PRIMARY KEY,
    login         VARCHAR(255) UNIQUE NOT NULL,
    name          VARCHAR(255),
    email         VARCHAR(255),
    bio           TEXT,
    company       VARCHAR(255),
    location      VARCHAR(255),
    avatar_url    TEXT,
    html_url      TEXT,
    public_repos  INTEGER      DEFAULT 0,
    followers     INTEGER      DEFAULT 0,
    following     INTEGER      DEFAULT 0,
    created_at    TIMESTAMPTZ,
    updated_at    TIMESTAMPTZ,
    ingested_at   TIMESTAMPTZ  DEFAULT NOW()
);

-- ─── Repositories ────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS repositories (
    id                  BIGINT PRIMARY KEY,
    name                VARCHAR(255)  NOT NULL,
    full_name           VARCHAR(512)  UNIQUE NOT NULL,
    description         TEXT,
    html_url            TEXT,
    clone_url           TEXT,
    language            VARCHAR(100),
    stargazers_count    INTEGER       DEFAULT 0,
    forks_count         INTEGER       DEFAULT 0,
    open_issues_count   INTEGER       DEFAULT 0,
    topics              TEXT[]        DEFAULT '{}',
    owner_id            BIGINT        REFERENCES users(id) ON DELETE SET NULL,
    default_branch      VARCHAR(255),
    created_at          TIMESTAMPTZ,
    updated_at          TIMESTAMPTZ,
    pushed_at           TIMESTAMPTZ,
    ingested_at         TIMESTAMPTZ   DEFAULT NOW()
);

-- ─── Commits ─────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS commits (
    sha               VARCHAR(40)  PRIMARY KEY,
    repository_id     BIGINT       REFERENCES repositories(id) ON DELETE CASCADE,
    message           TEXT,
    author_login      VARCHAR(255),
    author_name       VARCHAR(255),
    author_email      VARCHAR(255),
    author_date       TIMESTAMPTZ,
    committer_name    VARCHAR(255),
    committer_email   VARCHAR(255),
    committer_date    TIMESTAMPTZ,
    html_url          TEXT,
    additions         INTEGER      DEFAULT 0,
    deletions         INTEGER      DEFAULT 0,
    changed_files     INTEGER      DEFAULT 0,
    ingested_at       TIMESTAMPTZ  DEFAULT NOW()
);

-- ─── Indexes ──────────────────────────────────────────────────────────────────
CREATE INDEX IF NOT EXISTS idx_repositories_owner_id   ON repositories(owner_id);
CREATE INDEX IF NOT EXISTS idx_repositories_language   ON repositories(language);
CREATE INDEX IF NOT EXISTS idx_commits_repository_id   ON commits(repository_id);
CREATE INDEX IF NOT EXISTS idx_commits_author_login    ON commits(author_login);
CREATE INDEX IF NOT EXISTS idx_commits_author_date     ON commits(author_date DESC);
