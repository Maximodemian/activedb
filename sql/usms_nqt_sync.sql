begin;

create table public.usms_nqt_owned (
    standard_id uuid primary key references public.standards_usa(id) on delete cascade,
    observed_at timestamptz not null default now()
);

alter table public.usms_nqt_owned enable row level security;
revoke all on table public.usms_nqt_owned from public, anon, authenticated;
grant select, insert, update, delete on table public.usms_nqt_owned to service_role;

create function public.sync_usms_nqt_v1(p_rows jsonb) returns jsonb
language plpgsql
security invoker
set search_path = pg_catalog, public
as $$
declare
    processed integer;
    removed integer;
begin
    if p_rows is null or jsonb_typeof(p_rows) <> 'array' or jsonb_array_length(p_rows) = 0 then
        raise exception 'Se requiere una lista no vacia de marcas USMS';
    end if;

    create temporary table usms_nqt_input on commit drop as
        select * from jsonb_to_recordset(p_rows) as r(
            ciclo text, genero text, edad text, estilo text, distancia_m integer,
            curso text, nivel text, tiempo_s numeric, standard_type text, season_year text
        );

    if exists (
        select 1 from pg_temp.usms_nqt_input r
        where r.standard_type is distinct from 'MASTERS'
           or r.nivel is distinct from 'NQT'
           or coalesce(r.curso, '') not in ('SCY', 'LCM')
           or coalesce(r.genero, '') not in ('F', 'M')
           or coalesce(r.season_year, '') !~ '^20[0-9]{2}$'
           or r.ciclo is distinct from r.season_year
           or coalesce(r.edad, '') not in (
               '18-24', '25-29', '30-34', '35-39', '40-44', '45-49',
               '50-54', '55-59', '60-64', '65-69', '70-74', '75-79', '80-84'
           )
           or r.tiempo_s is null or r.tiempo_s::text in ('NaN', 'Infinity', '-Infinity')
           or r.tiempo_s <= 0 or r.tiempo_s >= 86400
           or not coalesce(
               (r.estilo = 'Freestyle' and r.distancia_m in (50,100,200)
                   or r.estilo in ('Backstroke','Breaststroke','Butterfly') and r.distancia_m in (50,100,200)
                   or r.estilo = 'IM' and r.distancia_m in (200,400)
                   or r.curso = 'SCY' and r.estilo = 'Freestyle' and r.distancia_m in (500,1000,1650)
                   or r.curso = 'LCM' and r.estilo = 'Freestyle' and r.distancia_m in (400,800,1500)
                   or r.curso = 'SCY' and r.estilo = 'IM' and r.distancia_m = 100), false
           )
    ) then
        raise exception 'Marca USMS invalida';
    end if;

    if (select count(distinct curso) from pg_temp.usms_nqt_input) <> 2
       or exists (
           select 1 from pg_temp.usms_nqt_input
           group by curso
           having count(distinct season_year) <> 1 or count(distinct genero) <> 2
       )
       or exists (
           select 1 from pg_temp.usms_nqt_input
           group by curso, genero
           having count(*) < 150 or count(distinct edad) <> 13
              or count(distinct (estilo, distancia_m)) <> case curso when 'SCY' then 18 else 17 end
       )
       or exists (
           select 1 from pg_temp.usms_nqt_input
           group by standard_type, season_year, genero, edad, estilo, distancia_m, curso, nivel
           having count(*) > 1
       ) then
        raise exception 'Cobertura o identidades USMS incompletas o duplicadas';
    end if;

    lock table public.standards_usa in share row exclusive mode;
    lock table public.usms_nqt_owned in share row exclusive mode;

    if exists (
        select 1 from pg_temp.usms_nqt_input r
        join public.standards_usa s
          on (s.standard_type,s.season_year,s.genero,s.edad,s.estilo,s.distancia_m,s.curso,s.nivel)
           = (r.standard_type,r.season_year,r.genero,r.edad,r.estilo,r.distancia_m,r.curso,r.nivel)
        left join public.usms_nqt_owned o on o.standard_id = s.id
        where o.standard_id is null
    ) then
        raise exception 'Hay marcas USMS existentes que no pertenecen a este sincronizador';
    end if;

    with saved as (
        insert into public.standards_usa
            (ciclo,genero,edad,estilo,distancia_m,curso,nivel,tiempo_s,standard_type,season_year)
        select ciclo,genero,edad,estilo,distancia_m,curso,nivel,tiempo_s,standard_type,season_year
        from pg_temp.usms_nqt_input
        on conflict (standard_type,season_year,genero,edad,estilo,distancia_m,curso,nivel)
        do update set ciclo = excluded.ciclo, tiempo_s = excluded.tiempo_s
        returning id
    )
    insert into public.usms_nqt_owned (standard_id, observed_at)
    select id, now() from saved
    on conflict (standard_id) do update set observed_at = excluded.observed_at;
    get diagnostics processed = row_count;

    delete from public.standards_usa s
    using public.usms_nqt_owned o
    where s.id = o.standard_id and s.standard_type = 'MASTERS' and s.nivel = 'NQT'
      and exists (select 1 from pg_temp.usms_nqt_input r
                  where r.curso = s.curso and r.season_year = s.season_year)
      and not exists (select 1 from pg_temp.usms_nqt_input r
                      where (r.standard_type,r.season_year,r.genero,r.edad,r.estilo,r.distancia_m,r.curso,r.nivel)
                          = (s.standard_type,s.season_year,s.genero,s.edad,s.estilo,s.distancia_m,s.curso,s.nivel));
    get diagnostics removed = row_count;

    return jsonb_build_object('processed', processed, 'removed', removed);
end;
$$;

revoke all on function public.sync_usms_nqt_v1(jsonb) from public, anon, authenticated;
grant execute on function public.sync_usms_nqt_v1(jsonb) to service_role;

commit;
