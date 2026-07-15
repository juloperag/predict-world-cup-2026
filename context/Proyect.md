# Predictor de partidos Mundial

Categoría P.A.R.A: Proyectos

[Untitled](Untitled%20385c52b861628085927af12edc98a228.csv)

[Untitled](Untitled%20385c52b861628043ba90c6a30548c0ff.csv)

[Planteamiento del Problema](https://app.notion.com/p/Planteamiento-del-Problema-385c52b8616280c0addec2e37fd20372?pvs=21)

[Especificación de Requisitos](https://app.notion.com/p/Especificaci-n-de-Requisitos-385c52b8616280baa74cd7b69fb2bc6b?pvs=21)

## 1. Fase de Entrenamiento (Model Building & Feature Engineering)

### Objetivo de la Fase

Construir, validar y serializar un ecosistema predictivo híbrido utilizando datos históricos de selecciones nacionales de los ultimos mundiales. El modelo aprenderá cómo los diferenciales de rendimiento macro (histórico) y micro (rendimiento acumulado y adaptativo dentro del propio torneo) se traducen en goles bajo diferentes niveles de presión competitiva.

### Fuentes de Datos

- **Ratings Elo (`eloratings.net`):** Fuerza pura y jerarquía histórica ponderada de las selecciones.
- **SoccerData / FBref (`FBref.com`):** Extracción automatizada de estadísticas avanzadas de partidos (métricas de proceso, volumen, intensidad y estilo táctico).

### Taxonomía de Variables (Feature Engineering)

Las variables individuales calculadas para cada selección antes de un enfrentamiento se clasifican en cuatro dimensiones críticas, incorporando la naturaleza acumulativa del torneo y el factor de presión de la fase:

### A. Variables Macro y de Contexto de Torneo

- `Elo_Current`: Rating neto de la selección en la fecha del análisis.
- `Elo_Trend_WCQ`: Variación neta del puntaje Elo en las eliminatorias al respectivo mundial.
- **`Stage_Importance` (Nueva Variable Ordinal):** Codificación numérica que representa la instancia del torneo. A mayor valor, mayor es la importancia, la presión psicológica y la tendencia de los equipos a mitigar riesgos:
    - **1** = Fase de Grupos
    - **2** = Dieciseisavos de Final (16vos - Introducido en el formato de 48 equipos)
    - **3** = Octavos de Final
    - **4** = Cuartos de Final
    - **5** = Semifinal
    - **6** = Final

*Nota para el entrenamiento histórico:* Para Mundiales pasados donde no existían los 16vos de final, los partidos de Octavos se codifican directamente como **3**, manteniendo la consistencia del nivel de importancia y presión de la fase a lo largo de la historia.

### B. Variables de Largo Plazo (Long-Term Form en eliminatorios WCQ)

*Calculadas mediante un promedio móvil ponderado exponencialmente (EWMA) sobre los partidos del de las eliminatorios al mundial.*

- `Avg_xG_WCQ` / `Avg_xGA_WCQ`: Goles esperados generados y concedidos por partido.
- `PPDA_WCQ`: Intensidad de presión alta.
- `Possession_WCQ`: Porcentaje de posesión de balón promedio.

### C. Variables de Corto Plazo / In-Tournament Form (Dinámica y Acumulativa)

*Métricas crudas calculadas como el promedio móvil simple de **todos los partidos disputados por la selección en el Mundial actual hasta el momento de la predicción ($N \ge 3$)**.*

- `Tournament_xG_Avg` / `Tournament_xGA_Avg`: Expectativa de gol acumulada a favor y en contra en el torneo actual.
- `Tournament_Possession_Avg`: Porcentaje de posesión promedio en lo que va del torneo.
- `Tournament_Shots_Avg` / `Tournament_SoT_Avg`: Volumen e intensidad de remates acumulados.

### D. Variables Ajustadas por Calidad del Rival Acumulada (Strength of Schedule - SoS)

*Contextualizan las métricas del torneo actual promediando la fortaleza histórica de **todos los $N$ rivales enfrentados hasta la fecha** en el Mundial.*

- **Elo Promedio de Rivales Enfrentados:**
    
    $\overline{\text{Elo}}_{\text{opp}} = \frac{1}{N} \sum_{i=1}^{N} \text{Elo}_{Ri}$
    
- **Índice de xG Ajustado del Torneo (`Adj_xG_Index`):**
    
    $\text{Adj\_xG\_Index} = \frac{1}{N} \sum_{i=1}^{N} \frac{\text{xG}_{\text{vs } Ri}}{\text{Avg\_xGA}_{Ri, 6M}}$
    
- **Índice de xGA Ajustado del Torneo (`Adj_xGA_Index`):**
    
    $\text{Adj\_xGA\_Index} = \frac{1}{N} \sum_{i=1}^{N} \frac{\text{xGA}_{\text{vs } Ri}}{\text{Avg\_xG}_{Ri, 6M}}$
    
- **Posesión Relativa del Torneo (`Rel_Possession`):**
    
    $\text{Rel\_Possession} = \frac{1}{N} \sum_{i=1}^{N} \left( \text{Possession}_{\text{vs } Ri} - (100 - \text{Avg\_Possession}_{Ri, 6M}) \right)$
    

### Estructura de Almacenamiento Atómico (Base de Datos Relacional)

Las tablas mantienen el almacenamiento de eventos puros e independientes. El campo `stage` en `match_results` es el encargado de gatillar la conversión a la variable numérica `Stage_Importance`.

### Tabla: `elo_ratings`

- `team_iso` (VARCHAR(3) - PK, FK)
- `evaluation_date` (DATE - PK)
- `elo_rating` (INTEGER)
- `elo_rank` (INTEGER)

### Tabla: `match_results`

- `match_id` (VARCHAR(50) - PK)
- `match_date` (DATE)
- `home_team_iso` (VARCHAR(3) - FK)
- `away_team_iso` (VARCHAR(3) - FK)
- `home_score` (INTEGER)
- `away_score` (INTEGER)
- `tournament` (VARCHAR(40))
- `stage` (VARCHAR(20)) *(Valores: 'Group Stage', 'Round of 32', 'Round of 16', 'Quarter-finals', 'Semi-finals', 'Final')*

### Tabla: `match_stats`

*Contiene dos registros por cada `match_id` (uno por bando).*

- `match_id` (VARCHAR(50) - PK, FK)
- `team_iso` (VARCHAR(3) - PK, FK)
- `opponent_iso` (VARCHAR(3) - FK)
- `xg` / `xga` (NUMERIC(4,2))
- `possession` (NUMERIC(4,1))
- `ppda` (NUMERIC(4,2))
- `shots` / `shots_on_target` (INTEGER)

### Metodología de Unificación (Dataset de Entrenamiento)

Para entrenar los modelos supervisados, los perfiles de datos individuales de los equipos se transforman en una única fila de enfrentamiento simétrica mediante **operaciones de diferencia ($\Delta$) e interacción cruzada**.

`[Perfil Histórico Equipo A] \
                             ---> [Resta Matricial y Cruces] ---> [Fila Única Histórica X_train]
[Perfil Histórico Equipo B] /`

La tabla final de entrenamiento (`training_dataset.csv`) consolida las diferencias unificadas ($\Delta$) junto con la importancia de la fase y las variables objetivo reales (*targets*) del pasado:

| **Campo / Feature Name** | **Operación Matemática** | **Tipo de Dato** | **Significado Técnico / Interpretación** |
| --- | --- | --- | --- |
| **`Stage_Importance`** | *Valor Directo (1 a 6)* | `INTEGER` | Modulador de la presión psicológica y contexto de la fase (1: Grupos, 6: Final). |
| **`Elo_Diff`** | $\text{Elo}_A - \text{Elo}_B$ | `INTEGER` | Diferencial de fuerza macro histórica entre ambas selecciones. |
| **`Elo_Trend_Diff`** | $\text{Trend}_A - \text{Trend}_B$ | `INTEGER` | Diferencial de inercia competitiva en los partidos de eliminatorias |
| **`xG_Diff_WCQ`** | $\text{Avg\_xG\_WCQ}_A - \text{Avg\_xG\_WCQ}_B$ | `NUMERIC` | Ventaja estructural en generación de peligro (proceso largo). |
| **`xGA_Diff_WCQ`** | $\text{Avg\_xGA\_WCQ}_A - \text{Avg\_xGA\_WCQ}_B$ | `NUMERIC` | Permisividad o solidez defensiva estructural (proceso largo). |
| **`PPDA_Diff_WCQ`** | $\text{PPDA\_WCQ}_A - \text{PPDA\_WCQ}_B$ | `NUMERIC` | Diferencia en la intensidad de la presión alta en las eliminatorias |
| **`Tournament_xG_Diff`** | $\text{Tour\_xG}_A - \text{Tour\_xG}_B$ | `NUMERIC` | Diferencial de peligro inmediato acumulado *en el torneo actual*. |
| **`Tournament_xGA_Diff`** | $\text{Tour\_xGA}_A - \text{Tour\_xGA}_B$ | `NUMERIC` | Diferencial de comportamiento defensivo acumulado *en el torneo*. |
| **`Opponent_Elo_Avg_Diff`** | $\overline{\text{Elo}}_{\text{opp}, A} - \overline{\text{Elo}}_{\text{opp}, B}$ | `INTEGER` | Diferencia en la dureza del calendario enfrentado en el torneo (SoS). |
| **`Adj_xG_Index_Diff`** | $\text{Adj\_xG}_A - \text{Adj\_xG}_B$ | `NUMERIC` | Eficiencia ofensiva neta en el torneo, ajustada por la defensa rival. |
| **`Adj_xGA_Index_Diff`** | $\text{Adj\_xGA}_A - \text{Adj\_xGA}_B$ | `NUMERIC` | Eficiencia defensiva neta en el torneo, ajustada por el ataque rival. |
| **`Rel_Possession_Diff`** | $\text{Rel\_Poss}_A - \text{Rel\_Poss}_B$ | `NUMERIC` | Diferencial de dominio de balón relativo a lo que los rivales suelen ceder. |
| **`Int_Atk_A_Def_B`** | $\text{Avg\_xG\_6M}_A \times \text{Avg\_xGA\_6M}_B$ | `NUMERIC` | Choque de estilos: Capacidad de daño de A vs. Resistencia de B. |
| **`Int_Atk_B_Def_A`** | $\text{Avg\_xG\_6M}_B \times \text{Avg\_xGA\_6M}_A$ | `NUMERIC` | Choque de estilos: Capacidad de daño de B vs. Resistencia de A. |
| `*target_home_score*` | *Valor Real del Partido* | `INTEGER` | **Target 1 (Dixon-Coles):** Goles reales anotados por el Equipo A. |
| `*target_away_score*` | *Valor Real del Partido* | `INTEGER` | **Target 2 (Dixon-Coles):** Goles reales anotados por el Equipo B. |
| `*target_outcome*` | *0 = Derrota A, 1 = Empate, 2 = Victoria A* | `INTEGER` | **Target 3 (CatBoost/Ridge):** Resultado en los 90 minutos reglamentarios. |

### Arquitectura del Modelo Híbrido

- **Capa 1A (Dixon-Coles):** Estima parámetros estáticos de ataque y defensa basados en el volumen de goles históricos a largo plazo.
- **Capa 1B (CatBoost Regressor):** Recibe las características diferenciales dinámicas y la variable `Stage_Importance`. Los árboles detectan combinaciones no lineales (ej. *Si Stage_Importance $\ge 4$ y Elo_Diff es bajo $\rightarrow$ penalizar xG esperado por tendencia al bloque bajo*).
- **Capa 2 (Regresión Logística Ridge - Meta-Modelo):** Consolida y calibra las salidas de la Capa 1 para emitir las probabilidades finales del tiempo regular.

### Flujo ETL de Entrenamiento

```
[Extracción: SoccerData/Elo] ──> [Persistencia: Tablas Atómicas]
                                           │
                                           ▼
[Data Splitting Histórico] <─── [Validación Temporal con Retrovisor]
            │
            ▼
[Feature Store Engine] ──> Calcula EWMA 6M + Índices SoS Ajustados por fecha
            │
            ▼
[Unificación Cross-Match] ──> Genera X_train (Diferenciales) e y_train (Goles)
            │
            ▼
[Model Fitting & Tuning] ──> Entrena Dixon-Coles, CatBoost y Ridge
            │
            ▼
[Serialización] ──> Exporta archivos binarios (.pkl / .cbm) a /models/
```

## 2. Fase de Producción (Live Inference & CLI System)

### Integración de Artefactos Entrenados

Los modelos guardados en `/models/` (`.pkl`, `.cbm`) se cargan de forma estática en memoria. Están preparados para recibir vectores de entrada que contengan la variable ordinal de fase y los promedios del torneo actual expandidos.

### Flujo de Actualización de Datos e Inferencia (Evolución en Fase Eliminatoria)

A diferencia del diseño estático inicial, el pipeline de producción ahora recalcula la forma acumulada dinámicamente según el partido que se desee predecir.

Por ejemplo, si el usuario solicita una predicción para un partido de **Cuartos de Final**, el sistema asimila que las selecciones ya jugaron 3 partidos de grupos, 1 partido de 16vos y 1 partido de octavos ($N=5$).

### Flujo de ejecución detallado (Sub-10 segundos):

Plaintext

```
Usuario ejecuta: python main.py predict --home MEX --away COL --stage "Quarter-finals"
                                   │
                                   ▼
             [CLI Layer: parseo de argumentos y mapeo de fase]
             └── Convierte "Quarter-finals" automáticamente a Stage_Importance = 4
                                   │
                                   ▼
             [ETL Script: Actualización incremental en Caliente]
             └── Scrapea e inserta en la DB los partidos de eliminación directa
                 que se hayan jugado hasta el día de hoy (16vos, octavos, etc.).
                                   │
                                   ▼
             [Feature Store Pipeline Dinámico]
             ├── 1. Extrae métricas base de 6 meses previas al Mundial.
             ├── 2. Filtra y promedia TODOS los partidos jugados en este Mundial
             │      por MEX y COL antes de esta fecha (N partidos).
             └── 3. Calcula los índices SoS ajustados basándose en los N rivales.
                                   │
                                   ▼
             [Matchup Unification Engine]
             └── Combina los perfiles calculados en una fila única X_matchup,
                 inyectando el valor numérico 4 en la columna Stage_Importance.
                                   │
                                   ▼
             [Inference Execution Layer (Dixon-Coles + CatBoost)]
             └── CatBoost lee el 4 (Cuartos) y ajusta las predicciones bajo el
                 patrón de comportamiento aprendido para fases avanzadas.
                                   │
                                   ▼
             [Meta-Model Stacking Layer (Ridge) & Overtime Module]
             └── Entrega probabilidades finales y, en caso de empate, activa
                 el desempate por penaltis/prórroga de forma obligatoria.
                                   │
                                   ▼
             [Terminal Presentation Layer]
             └── Muestra los resultados limpios e intuitivos en la consola.
```

### Matriz de Entradas, Procesos y Salidas del Sistema CLI (Actualizada)

| **Componente** | **Tipo de Entrada** | **Proceso Interno** | **Producto / Salida** |
| --- | --- | --- | --- |
| **Interfaz CLI** | Parámetros de consola:
`--home MEX`
`--away COL`
`--stage "Quarter-finals"` | Valida las selecciones y mapea la cadena de texto de la fase a su equivalente ordinal numérico (`Stage_Importance = 4`). | Argumentos limpios y estandarizados para el orquestador. |
| **Capa de Datos (ETL)** | Base de datos local e Internet (FBref Live). | Descarga e indexa los partidos de octavos/16vos recién jugados, manteniendo la consistencia temporal libre de duplicados. | Tablas atómicas actualizadas al día de la consulta. |
| **Feature Engine Live** | Registros de las tablas de la DB y `Stage_Importance`. | Consulta relacional que agrupa los $N$ partidos previos del torneo actual para promediar métricas crudas y calcular los ratios SoS ajustados. | Un dataframe de una sola fila (`X_matchup`) que incluye la métrica de fase y las variables acumulativas del torneo. |
| **Pipeline Predictivo** | `X_matchup` (Vector unificado). | Inferencia combinada. CatBoost evalúa el peso de la importancia de la fase junto con la inercia acumulada del torneo. | Distribución calibrada de probabilidades de los 90 minutos y goles esperados. |
| **Presentador CLI** | Array de salidas numéricas del Meta-Modelo. | Formateo estético utilizando tablas y colores estructurales. | **Reporte Final:** Desglose de probabilidades de clasificar, xG por equipo y análisis contextual del peso de la fase. |

Este diseño conceptual modificado garantiza que el sistema no pierda información valiosa a lo largo del torneo. Un equipo que llega a la final con una racha de 6 partidos invicto y un `Adj_xG_Index` robusto frente a rivales de alto Elo será correctamente valorado por el modelo, capturando la verdadera esencia y evolución de la alta competencia en una Copa del Mundo.

El documento queda completamente listo para servir como base de desarrollo y congelar los requisitos de diseño.