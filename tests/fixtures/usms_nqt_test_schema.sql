create role anon nologin;
create role authenticated nologin;
create role service_role nologin bypassrls;

create table public.standards_usa (
    id uuid primary key default gen_random_uuid(),
    ciclo text, genero text, edad varchar, estilo text, distancia_m integer,
    curso text, nivel text, tiempo_s numeric, season_year varchar, standard_type text
);
create unique index standards_usa_uq on public.standards_usa
    (standard_type, season_year, genero, edad, estilo, distancia_m, curso, nivel);
grant select, insert, update, delete on public.standards_usa to service_role;

create function public.reject_test_time() returns trigger language plpgsql as $$
begin
    if new.tiempo_s = 999 then
        raise exception 'injected database error';
    end if;
    return new;
end;
$$;
create trigger reject_test_time before insert or update on public.standards_usa
    for each row execute function public.reject_test_time();
