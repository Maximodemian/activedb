# Open Scraper – fuentes
Este scraper usa PDFs públicos (OPEN) para poblar:

- `public.standards_usa`
- `public.standards_cadda`

Fuentes actuales:
- USA Swimming Motivational Standards 2024-2028 (Age Group) (PDF)  -> `usa_2024_2028_age_group`
- CADDA Marcas Mínimas 2023/2024 (PDF) -> `cadda_minimas_2023_2024`

Notas:
- `tabula-py` requiere Java.
- El parser guarda CSVs debug en `out/debug/*` para ajustar heurísticas si cambia el layout del PDF.
- La lectura USA exige grupos de edad, género, seis niveles ordenados y
  los eventos individuales esperados para cada edad y curso del PDF 2024-2028.
  Si cambia el programa del PDF, se debe revisar esta validación.
  No se escriben filas con identidad incompleta o contradictorias;
  errores de descarga, parseo o escritura producen salida no exitosa.
- Para comprobar un PDF obtenido previamente sin hacer solicitudes de red ni
  escribir en Supabase: `python scrape_open_standards.py --run
  usa_2024_2028_age_group --input-pdf /ruta/al/archivo.pdf`. El modo local no
  admite `--upsert` y no verifica por sí solo la procedencia del archivo.
- La fuente CADDA indicada es histórica (2023/2024). No se debe reactivar su
  carga automática sin identificar y validar la fuente vigente y los permisos
  de uso correspondientes.
- La carga requiere seleccionar explícitamente USA con
  `--run usa_2024_2028_age_group --upsert`. La carga CADDA y la carga
  simultánea de ambas fuentes están bloqueadas. El workflow de USA está
  preparado para carga manual y semanal, comprueba el destino Suite y exige
  los secretos `SUPABASE_URL` y `SUITE_SCRAPER_SERVICE_ROLE_KEY`. Su ejecución depende de que
  esté habilitado y de que los secretos correspondan al proyecto Suite.
- La prueba local de USA usó PostgreSQL/PostgREST aislados: la carga se repitió
  sin cambiar filas ni identificadores y un error de base revirtió la petición
  completa. El 6 de diciembre de 2026 se ejecutó el upsert en Suite:
  las 5364 marcas coinciden con la fuente analizada, se conservaron los IDs
  existentes y no cambiaron las demás filas. Antes de cargar se guardó una
  copia privada de toda la tabla; se comprobó su restauración en PostgreSQL
  aislado. La prueba no verifica una restauración integral de Supabase. Una
  ejecución posterior de GitHub Actions procesó las 5364 marcas y completó el
  upsert el 6 de diciembre de 2026.
- El upsert no elimina filas antiguas o incompletas: su revisión y eventual
  limpieza requieren un respaldo y un plan de recuperación antes de producción.
- Quedaron intactas 325 filas antiguas de AGE_GROUP sin género o edad.
