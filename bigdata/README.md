# CookPilot — Procesamiento Big Data con Apache Spark

## 1. Descripción

Esta implementación utiliza **Apache Spark 4.2.0 y PySpark** para analizar los datos de CookPilot almacenados en **SQL Server 2022**.

El procesamiento se realiza por lotes, mediante JDBC local o un snapshot Parquet en Google Colab. El script local consulta SQL Server sin modificar sus registros; ambos entornos ejecutan los análisis A, B y C, con un módulo EDA adicional, y generan CSV, PNG y un reporte JSON.

El archivo principal es:

`bigdata/E-06_cookpilot_bigdata_spark.py`

**Análisis implementados:**

- **EDA — Análisis exploratorio:** perfil de ocho tablas, nulos, estadística descriptiva, cuartiles, IQR, correlación, tendencias y contingencia de estados.

- **A — Recorrido culinario:** relaciones entre planificación, productos de compra y sesiones de cocina.
- **B — Comportamiento de usuarios:** actividad por mes, participación en procesos y recurrencia.
- **C — Sesiones de cocina:** finalización, duración y diferencias entre tiempos registrados y estimados.

La solución fue comprobada con datos sintéticos del periodo comprendido entre el 23 de marzo y el 23 de septiembre de 2026. No utiliza AWS S3, Hadoop HDFS, Kafka ni un clúster multinodo.

## 2. Requisitos

El entorno original de ejecución utilizó:

| Componente | Versión o requisito |
|---|---|
| Sistema operativo | Windows 11 |
| SQL Server | 2022 |
| Apache Spark | 4.2.0 |
| Python | 3.14.2 |
| Java JDK | 24.0.2 |
| Microsoft JDBC Driver | 13.6.0 |
| Controlador nativo JDBC | `mssql-jdbc_auth-13.6.0.x64.dll` |
| Matplotlib | Necesario para generar gráficos PNG |
| Git LFS | Necesario para descargar la base de datos |

Las versiones indicadas corresponden al entorno comprobado. No se ha validado esta implementación con todas las posibles combinaciones de versiones.

Para la ruta JDBC local debe existir una instancia de SQL Server con la base `CookPilot`, incluyendo sus tablas dimensionales y operacionales. Las instrucciones para restaurarla se encuentran en el [README principal](../README.md). Para Google Colab únicamente se requiere el snapshot Parquet y el notebook.

## 3. Instalación de Apache Spark

### 3.1. Preparar Java y Python

Instalar Java JDK y Python, comprobando que sean accesibles desde PowerShell:

```powershell
java -version
```

```powershell
python --version
```

Configurar `JAVA_HOME` apuntando al directorio donde esté instalado el JDK y asegurarse de que Python y Java estén disponibles en `PATH`.

### 3.2. Preparar Spark 4.2.0

Descargar y extraer la distribución de Apache Spark 4.2.0.

El entorno original utilizó esta ubicación:

```text
C:\spark\
├── bin\
├── conf\
├── jars\
└── ...
```

Configurar Spark para la sesión de PowerShell:

```powershell
$env:SPARK_HOME="C:\spark"; $env:Path="C:\spark\bin;$env:Path"
```

Comprobar su disponibilidad:

```powershell
spark-submit --version
```

El comando debe mostrar la versión de Apache Spark instalada.

### 3.3. Instalar Matplotlib

Para generar las visualizaciones se requiere Matplotlib. Rich es opcional para la presentación en terminal:

```powershell
python -m pip install matplotlib rich
```

Si Matplotlib no está disponible, el programa puede producir los CSV y el reporte JSON, pero no generará los PNG.

## 4. Configuración del controlador JDBC

Spark se conecta a SQL Server utilizando el controlador JDBC de Microsoft y autenticación integrada de Windows.

Es necesario descargar el Microsoft JDBC Driver 13.6.0, colocar su archivo JAR compatible con Java en la carpeta de bibliotecas de Spark y copiar la DLL de autenticación nativa correspondiente a Windows x64.

La instalación utilizada en las pruebas tuvo esta estructura:

```text
C:\spark\
├── jars\
│   └── sqlserver-jdbc.jar
│
└── jdbc\
    └── mssql-jdbc_auth-13.6.0.x64.dll
```

`sqlserver-jdbc.jar` es el nombre utilizado localmente para el archivo JAR del controlador Microsoft JDBC.

El directorio `C:\spark\jdbc` debe contener la DLL para que Java pueda localizarla durante la autenticación integrada.

No es necesario almacenar nombres de usuario ni contraseñas en el programa. La conexión utiliza la identidad de Windows que ejecuta el proceso.

## 5. Preparación de SQL Server

La conexión predeterminada del programa es:

| Parámetro | Valor |
|---|---|
| Servidor | `127.0.0.1` |
| Puerto | `1433` |
| Base de datos | `CookPilot` |
| Autenticación | Integrada de Windows |
| Tipo de conexión | JDBC |
| Operaciones sobre SQL Server | Solo lectura |

Para comprobar que el puerto responde:

```powershell
Test-NetConnection 127.0.0.1 -Port 1433
```

En SQL Server Management Studio, comprobar que la base contiene registros:

```sql
USE CookPilot;

SELECT
    (SELECT COUNT(*) FROM dbo.fact_planning) AS planificaciones,
    (SELECT COUNT(*) FROM dbo.fact_shopping_item) AS productos_compra,
    (SELECT COUNT(*) FROM dbo.fact_cooking_session) AS sesiones_cocina,
    (SELECT COUNT(*) FROM dbo.dim_date) AS fechas,
    (SELECT COUNT(*) FROM dbo.dim_user) AS usuarios;
```

Para el conjunto utilizado en el proyecto, los resultados esperados son:

| Campo | Registros |
|---|---:|
| Planificaciones | 23 769 |
| Productos de compra | 144 829 |
| Sesiones de cocina | 13 093 |
| Fechas | 185 |
| Usuarios | 100 |

Si el servidor utiliza otro nombre, puerto o base de datos, estos valores se pueden modificar mediante los parámetros del programa.

## 6. Ejecución del programa

Abrir PowerShell en la raíz del repositorio `CookPilot-BI-BigData`.

Comprobar que Spark esté disponible. Si no se encuentra en `PATH`, ejecutar:

```powershell
$env:SPARK_HOME="C:\spark"; $env:Path="C:\spark\bin;$env:Path"
```

Ejecutar el programa:

```powershell
$env:JAVA_TOOL_OPTIONS="-Djava.library.path=C:\spark\jdbc"; $env:Path="C:\spark\jdbc;$env:Path"; spark-submit --driver-library-path "C:\spark\jdbc" ".\bigdata\E-06_cookpilot_bigdata_spark.py"
```

**Explicación del comando:**

- `JAVA_TOOL_OPTIONS` establece la ubicación de la biblioteca nativa de autenticación.
- `Path` incorpora el directorio que contiene la DLL.
- `spark-submit` inicia la aplicación PySpark.
- `--driver-library-path` permite localizar la biblioteca nativa desde el proceso controlador de Spark.
- `bigdata\E-06_cookpilot_bigdata_spark.py` es el programa de análisis.

La configuración predeterminada ejecuta Spark con **dos núcleos locales y cuatro particiones de transformación**. La lectura JDBC utiliza una partición por tabla.

La conexión incluye `encrypt=true` y `trustServerCertificate=true`. El tráfico se cifra, pero la validación de la cadena de confianza del certificado del servidor no es completa; esta configuración corresponde al entorno académico local.

## 7. Resultados generados

Por defecto, el script local utiliza las carpetas de evidencias del repositorio:

```text
bigdata/
├── resultados/        # E-08_*.csv y E-10_reporte_ejecucion.json
└── graficos/          # E-08_*.png
```

Para conservar los resultados publicados y ejecutar pruebas aisladas, utilizar `--output`. En ese caso se crea un subdirectorio `ejecucion_YYYYMMDD_HHMMSS` dentro del directorio indicado, con los CSV, PNG y JSON de esa ejecución.

| Modalidad | CSV | PNG | JSON |
|---|---:|---:|---:|
| A/B/C | 8 | 4 | 1 |
| A/B/C + EDA | 18 | 10 | 1 |

El número de PNG depende de que la generación de gráficos esté habilitada y existan datos válidos. El reporte registra configuración, fuentes, controles de calidad, resultados, memoria JVM, tiempos y estado final. Una ejecución correcta finaliza con estado `completado`.

Los archivos publicados se encuentran en [resultados/](resultados/) y [graficos/](graficos/). Las pruebas comparativas originales permanecen en [experimentos/](experimentos/).

## 8. Configuración de las ejecuciones

El programa admite los siguientes parámetros:

| Parámetro | Valor predeterminado | Función |
|---|---|---|
| `--host` | `127.0.0.1` | Dirección de SQL Server |
| `--port` | `1433` | Puerto de conexión |
| `--database` | `CookPilot` | Base de datos |
| `--cores` | `2` | Núcleos de procesamiento local |
| `--partitions` | `4` | Particiones de transformación |
| `--window-days` | `7` | Ventana temporal del análisis A |
| `--output` | No indicado | Directorio base para ejecuciones aisladas; por defecto utiliza las carpetas de evidencias |
| `--eda` | Desactivado | Habilita el análisis exploratorio completo |
| `--sin-graficos` | Desactivado | Omite la generación de PNG |
| `--presentacion` | Desactivado explícitamente | Fuerza paneles y tablas de terminal incluso sin TTY |

Por ejemplo, para utilizar cuatro núcleos y ocho particiones:

```powershell
$env:JAVA_TOOL_OPTIONS="-Djava.library.path=C:\spark\jdbc"; $env:Path="C:\spark\jdbc;$env:Path"; spark-submit --driver-library-path "C:\spark\jdbc" ".\bigdata\E-06_cookpilot_bigdata_spark.py" --cores 4 --partitions 8
```

El programa realiza las mismas operaciones analíticas, modificando la configuración de procesamiento local.

Para una demostración integral con EDA y presentación progresiva, añadir `--eda --presentacion` al comando principal. En terminal interactiva, la presentación también se activa de forma predeterminada cuando no se indica `--output`.

## 9. Reproducción experimental

Se evaluaron tres escenarios:

| Escenario | Núcleos | Particiones | Repeticiones | Promedio registrado |
|---|---:|---:|---:|---:|
| EXP-BD-01 | 1 | 1 | 3 | 30,41 s |
| EXP-BD-02 | 2 | 4 | 3 | 30,51 s |
| EXP-BD-03 | 4 | 8 | 3 | 27,70 s |

Los once reportes JSON originales, correspondientes a nueve ejecuciones comparativas, un fallo controlado y una recuperación manual, se encuentran en:

`bigdata/experimentos/E-09_reportes_pruebas_bigdata.zip`

Para repetir las nueve pruebas desde la raíz del repositorio:

```powershell
$env:JAVA_TOOL_OPTIONS="-Djava.library.path=C:\spark\jdbc"; $env:Path="C:\spark\jdbc;$env:Path"; foreach ($cfg in @(@(1,1),@(2,4),@(4,8))) { foreach ($rep in 1..3) { Write-Host "PRUEBA: cores=$($cfg[0]) particiones=$($cfg[1]) repeticion=$rep"; spark-submit --driver-library-path "C:\spark\jdbc" ".\bigdata\E-06_cookpilot_bigdata_spark.py" --cores $cfg[0] --partitions $cfg[1] --sin-graficos --output ".\pruebas_bigdata_locales"; if ($LASTEXITCODE -ne 0) { throw "Fallo la prueba de rendimiento" } } }
```

La opción `--sin-graficos` evita que la generación de PNG altere la comparación de tiempos de procesamiento.

Las duraciones pueden variar entre equipos, incluso con la misma configuración.

## 10. Prueba de fallo y recuperación

La prueba de resiliencia utilizó intencionalmente un puerto incorrecto.

**Fallo controlado:**

```powershell
$env:JAVA_TOOL_OPTIONS="-Djava.library.path=C:\spark\jdbc"; $env:Path="C:\spark\jdbc;$env:Path"; spark-submit --driver-library-path "C:\spark\jdbc" ".\bigdata\E-06_cookpilot_bigdata_spark.py" --port 1 --sin-graficos --output ".\pruebas_bigdata_locales"; Write-Host "Codigo de salida: $LASTEXITCODE"
```

Se espera un código de salida distinto de cero, acompañado de un reporte con estado `fallido`.

**Recuperación manual:**

```powershell
$env:JAVA_TOOL_OPTIONS="-Djava.library.path=C:\spark\jdbc"; $env:Path="C:\spark\jdbc;$env:Path"; spark-submit --driver-library-path "C:\spark\jdbc" ".\bigdata\E-06_cookpilot_bigdata_spark.py" --port 1433 --sin-graficos --output ".\pruebas_bigdata_locales"; Write-Host "Codigo de salida: $LASTEXITCODE"
```

El resultado esperado es un código 0 y la finalización de los análisis.

Esta prueba demuestra detección de errores y recuperación mediante una nueva ejecución; no constituye una implementación de recuperación automática ni alta disponibilidad.

## 11. Reproducción mediante Parquet y Google Colab

El [notebook autocontenido](E-06_CookPilot_BigData_Colab.ipynb) reproduce el procesamiento sin SQL Server ni JDBC en el runtime de Colab.

[![Abrir en Google Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Paz1CP/CookPilot-BI-BigData/blob/main/bigdata/E-06_CookPilot_BigData_Colab.ipynb)

1. Descargar [cookpilot_snapshot_parquet.zip](cookpilot_snapshot_parquet/cookpilot_snapshot_parquet.zip).
2. Guardarlo en la raíz de Google Drive o cargarlo directamente durante el bloque 02.
3. Ejecutar los diez bloques del notebook en orden. EDA está habilitado de forma predeterminada; la configuración inicial usa dos núcleos y cuatro particiones.
4. Descargar el ZIP de resultados del bloque 10, con los directorios `resultados/` y `graficos/`.

El pipeline valida las fuentes, muestra tablas y figuras de EDA, A, B y C al terminar cada etapa y cierra la sesión Spark en el resumen. El tiempo de procesamiento excluye las pausas de presentación entre etapas.

El [manifiesto](cookpilot_snapshot_parquet/manifest.json) describe ocho fuentes: planning, shopping, cooking, date, category, session_status, users y origins. El [exportador Parquet](cookpilot_snapshot_parquet/exportar_dataset_parquet.py) permite crear un snapshot nuevo a partir de SQL Server. Utilizar rutas de salida nuevas con `--output` y `--zip-output` para evitar sobrescribir el snapshot existente.

Los tiempos de Colab y de ejecuciones con EDA son independientes de los benchmarks JDBC originales, realizados sin EDA ni gráficos.

## 12. Limitaciones

Esta implementación corresponde a una demostración académica con datos sintéticos.

- Spark se ejecuta sobre una computadora, no en un clúster multinodo.
- La ingesta es por lotes, no en tiempo real.
- El programa no modifica ni vuelve a guardar los datos en SQL Server.
- La relación entre planificación y compras es verificable mediante los registros de origen.
- La relación entre planificación y sesiones de cocina es una asociación temporal estimada, no una conversión causal demostrada.
- Los resultados no permiten inferir comportamientos comerciales de usuarios reales.
- Colab es un entorno complementario de reproducción; no se implementaron almacenamiento distribuido, orquestación automática ni servicios de producción en la nube.

La ejecución histórica comprobada el 9 de octubre de 2026 terminó correctamente en **36,75 segundos**, procesando los tres análisis y generando ocho CSV, cuatro gráficos y su reporte JSON.
