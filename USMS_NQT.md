# USMS Masters: marcas de clasificación

`update_masters.py` lee las tablas HTML oficiales de NQT para los campeonatos
nacionales USMS. Selecciona la temporada más reciente publicada para cada
curso (SCY y LCM) y exige ambos géneros, encabezados de edad y pruebas
completos. No son récords ni estándares de piscina corta en metros (SCM).
USMS no establece NQT para mayores de 85 años. La tabla más reciente publicada
puede corresponder a un campeonato ya disputado: el año identifica el
campeonato, no garantiza que siga vigente.

```sh
python update_masters.py --dry-run
# Requiere SUPABASE_URL y SUPABASE_SERVICE_ROLE_KEY del proyecto Suite
python update_masters.py --upsert
```

La función `sync_usms_nqt_v1`, instalada con `sql/usms_nqt_sync.sql`, sincroniza
ambos cursos en una sola transacción. Conserva los años anteriores e IDs
existentes del sincronizador, retira solo sus propias filas que pasaron a
`NO TIME` y rechaza colisiones con filas de otro origen. Luego el script
comprueba los valores persistidos. Los PDF históricos se pueden examinar con
`--dry-run --source pdf`, pero no se pueden cargar.

La primera carga en Suite incluyó 468 marcas SCY 2027 y 436 LCM 2026. El
workflow `Actualizar Masters USA` usa `SUPABASE_URL` y
`SUITE_SCRAPER_SERVICE_ROLE_KEY`; está programado semanalmente y puede
ejecutarse manualmente. El 6 de diciembre de 2026 una ejecución de GitHub
Actions sincronizó y verificó las 904 marcas sin retirar ninguna.
