-- Resultados de competicion, no una lista de records homologados.
begin;

create table public.omega_result_snapshots (
    source_url text not null,
    content_sha256 text not null check (content_sha256 ~ '^[0-9a-f]{64}$'),
    page_url text not null,
    result_count integer not null check (result_count > 0),
    snapshot jsonb not null,
    collected_at timestamptz not null default now(),
    observed_at timestamptz not null,
    primary key (source_url, content_sha256),
    check (snapshot ->> 'source' is not null and snapshot ->> 'source' = source_url),
    check (snapshot -> 'results' is not null and jsonb_typeof(snapshot -> 'results') = 'array'),
    check (jsonb_array_length(snapshot -> 'results') = result_count)
);

alter table public.omega_result_snapshots enable row level security;
revoke all on table public.omega_result_snapshots from public, anon, authenticated;
grant select, insert, update on table public.omega_result_snapshots to service_role;

commit;
