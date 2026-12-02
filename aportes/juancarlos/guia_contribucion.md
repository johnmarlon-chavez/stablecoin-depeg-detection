# Guía de contribución al repositorio

**Responsable:** Juan Carlos Vilca Jimenez

Reglas para que el historial del repositorio sea claro y cada integrante tenga commits propios.

## 1. Formato de los mensajes de commit

Se usa Conventional Commits: `tipo(alcance): descripcion en minusculas`.

| Tipo | Cuándo se usa | Ejemplo |
|---|---|---|
| `feat` | Funcionalidad nueva | `feat(calidad): verificacion independiente de la capa de consumo` |
| `fix` | Corrección de un error | `fix(calidad): fijar la carpeta de salida de verificar_consumo` |
| `docs` | Solo documentación | `docs(readme): agregar indice de secciones` |
| `refactor` | Cambio de código sin cambiar el resultado | `refactor(src): separar lectura y escritura en quality.py` |
| `test` | Pruebas | `test(live): agregar prueba de reconexion` |
| `perf` | Mejora de rendimiento | `perf(join): usar broadcast en el cruce con klines` |
| `chore` | Mantenimiento (dependencias, configuración) | `chore(deps): agregar pytest a requirements` |

## 2. Flujo de trabajo

```bash
git checkout main
git pull origin main
git checkout -b tipo/descripcion-corta
# ... cambios ...
git add <archivos concretos>
git commit -m "tipo(alcance): descripcion"
git push -u origin tipo/descripcion-corta
gh pr create --base main --fill
```

- Agregar archivos por nombre (`git add README.md`), no con `git add .`, para no subir cambios ajenos.
- Antes de empezar, siempre `git pull origin main`.
- Los aportes individuales van en `aportes/<nombre>/`.

## 3. Qué no se sube

Ya está cubierto en `.gitignore`:

- Datos completos: `zona_cruda/`, `data/raw/`, `data/processed/`, `*.zip`, `*.parquet` (excepto `data/features.parquet` y `data/klines_clean/`).
- Estado en vivo: `tablero/en_vivo.json` y `live_buffer/`.
- Temporales: `__pycache__/`, `.ipynb_checkpoints/`, `spark-warehouse/`.

Tampoco se suben contraseñas, tokens ni datos personales.

## 4. Configuración recomendada en WSL

Evita que aparezcan archivos modificados que nadie tocó (permisos y saltos de línea de Windows):

```bash
git config core.fileMode false
git config core.autocrlf input
```
