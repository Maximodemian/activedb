# Resultados de Omega Timing

`scrape_omega.py` analiza LENEX 3.0 publicados por Omega y permite comparar
resultados con una referencia mundial en JSON. Las coincidencias o mejoras
son candidatas no verificadas, no una confirmación de récord. La comparación
no reconstruye la progresión histórica ni detecta récords de parciales.

`omega_supabase.py` guarda resultados de competición en
`public.omega_result_snapshots`, sin modificar `records_standards`. La tabla
usa RLS y solo tiene permisos de lectura/escritura para `service_role`; no está
integrada con los dashboards. Cada versión se identifica por URL LENEX y hash
del contenido normalizado; las repeticiones actualizan `observed_at` y las
correcciones conservan la versión anterior.

```sh
# Diagnóstico sin credenciales ni escritura
python omega_supabase.py --discover
# Carga; requiere SUPABASE_URL y SUPABASE_SERVICE_ROLE_KEY
python omega_supabase.py --discover --upsert
python omega_supabase.py --url https://www.omegatiming.com/2025/world-aquatics-championships-swm-live-results --upsert
```

La creación de la tabla está en `sql/omega_result_snapshots.sql`; se aplicó al
proyecto Suite `kwobrcdhsoqfhwjykfsf`. La carga inicial incluyó Beijing 2026
(2792 resultados), Austin 2026 (2239) y Singapur 2025 (2790).

El workflow usa `SUPABASE_URL` y el secret `SUITE_SCRAPER_SERVICE_ROLE_KEY` y puede
ejecutarse manualmente con `check_only` para comprobar el acceso a Supabase
sin consultar Omega. Su programación diaria busca en el
índice de Omega competiciones de
natación terminadas en los últimos 14 días. No cubre competiciones que no
estén en ese índice, XML que no sea LENEX 3.0, récords de parciales ni
correcciones publicadas fuera de esa ventana; para esos casos se puede indicar
la URL manualmente. Un evento sin LENEX válido causa fallo de la ejecución:
los otros eventos válidos procesados se conservan. El flujo no modifica
automáticamente las marcas que muestran los dashboards.

El 6 de diciembre de 2026 la verificación de acceso a Supabase desde GitHub
Actions pasó, pero las consultas a Omega desde ese runner no funcionaron. En un
diagnóstico, el cliente identificado como `MDV-Omega-Diagnostic/1.0` recibió
un error HTTP/2 sin respuesta HTTP, mientras una consulta genérica de `curl`
recibió HTTP 200. No se conoce con certeza la causa. El workflow fue pausado
manualmente para evitar reintentos automáticos; se necesita un mecanismo de
acceso autorizado y una ejecución completa exitosa antes de reactivarlo. Una
nueva prueba el mismo día reprodujo el error HTTP/2 con el cliente identificado
y HTTP 200 con `curl`, sin aclarar si se trata de un bloqueo o una falla técnica.
Para consultar un acceso estable o reportar el diagnóstico se puede contactar a
[Swiss Timing](https://www.swisstiming.com/Company/ContactCorgemont)
(`info@swisstiming.com`), que distribuye resultados de competiciones.
