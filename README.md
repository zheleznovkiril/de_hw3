# ДЗ-3 Аналитическая витрина и дашборд

Продолжение ДЗ-2 https://github.com/zheleznovkiril/de_hw2 
Источник тот же https://jsonplaceholder.typicode.com/posts
## Как идут данные

API -> Airflow -> PostgreSQL (stg) -> dbt (ods) -> dbt (dm) -> Superset

mart_dag строит витрину и запускает её проверки

## Потребитель
Витрина для редактора, который проверяет наполнение сайта.  
Вопросы, на которе отвечает витрина:  
- Сколько всего постов? 
- Кто сколько написал? 
- У каких авторов тексты в среднем длиннее?

## Витрина

dm.posts_by_user - плоская агрегированная витрина, одна строка на автора. user_id - pk и измерение.
Данные берутся из ods, история из stg в расчёт не входит

- post_count - число постов автора, шт
- body_chars - сумма длин body, символы. Пробелы и переводы строк входят в длину
- Средняя длина в BI - `SUM(body_chars) / NULLIF(SUM(post_count), 0)`, символов на пост

В БД это view. Повторный запуск дага пересоздаёт вьюху и делает сверку, число строк и суммы на том же входе сохраняются

## Как запустить

Для запуска нужен Docker Desktop (далее команды для Windows)

1. Надо склонировать проект и перейти в папку

   ```powershell
   git clone <ссылка на репозиторий>
   cd <папка с проектом>
   ```

2. Дальше надо сделать локальную конфигурацию:

   ```powershell
   Copy-Item .env.example .env
   ```

3. Дальше надо поднять PostgreSQL и Airflow:

   ```powershell
   docker compose up -d --build --wait
   docker compose ps -a
   ```

4. Дальше можно подключаться к airflow и postgres через заданные креды и запускать DAG'и

5. Поднять Superset и создать дашборд

   ```powershell
   docker compose build superset
   docker compose run --rm superset-init
   docker compose up -d --wait superset
   docker compose exec -T superset python /app/course_scripts/setup_bi.py
   ```
6. Открыть Superset и ввести креды

## Дашборд и сверка

- Всего постов, шт. - SUM(post_count)
- Средняя длина поста по авторам - сумма символов, делённая на число постов автора
- Посты и символы по авторам - таблица с user_id (ID автора), post_count (шт.) и body_chars (символы)

В фильтре 'ID автора' выбрать нужный id и нажать 'Apply filters'. После обычного запуска KPI показывает 10 постов, после
фильтра нужен user_id


## Демонстрация

Запуск DAG'а с витриной  
![img.png](evidence/mart_dag.png)  

Дашборд  
![img.png](evidence/dash.png)  

Данные в БД  
![img.png](evidence/dm_1.png)
![img.png](evidence/dm_2.png)
![img.png](evidence/dm_3.png)
