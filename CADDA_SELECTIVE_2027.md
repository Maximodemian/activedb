# Diagnóstico de normas selectivas CADDA 2027

`update_clasificacion_corte.py` funciona únicamente en modo diagnóstico y no
escribe en Supabase. Para los documentos CADDA publicados para los Juegos
Panamericanos de Lima y el Mundial de Budapest 2027:

```sh
python update_clasificacion_corte.py --dry-run --source lima-2027
python update_clasificacion_corte.py --dry-run --source budapest-2027
```

El 6 de diciembre de 2026 se extrajeron 34 referencias CADDA de Lima y 68
marcas A/B de Budapest. Las pruebas de 50 espalda, pecho y mariposa de Lima
corresponden al cupo de Barranquilla y se etiquetan separadamente. Alcanzar
un tiempo no garantiza selección: rigen cupos, períodos, condiciones y demás
criterios de las normas oficiales. Las tablas se verifican por género, prueba,
cobertura y estructura; cambios del documento pueden exigir adaptar el parser.
Las URL están fijadas a 2027 y no descubren automáticamente normas futuras.
Ambos diagnósticos se ejecutaron con éxito en GitHub Actions el 6 de diciembre
de 2026.

La carga sigue bloqueada: `clasificacion_corte` no conserva la procedencia ni
los períodos de vigencia, y el dashboard actual no comunica las condiciones de
selección. Deben resolverse esos puntos y una sincronización transaccional
antes de habilitar la escritura. El workflow solo ofrece diagnóstico manual.
Los documentos de CADDA están sujetos a su aviso legal; verificar los derechos
correspondientes antes de distribuir la suite o usar los datos comercialmente.
