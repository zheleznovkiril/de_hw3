import json
import os
from urllib.parse import quote_plus
from superset import db, security_manager
from superset.app import create_app


TITLE = "Посты по авторам"
SLUG = "hw3-posts"
METRICS = [
    ("posts", "Посты, шт.", "SUM(post_count)", ",.0f"),
    ("avg_body_chars", "Длина текста, символов на пост", "SUM(body_chars) / NULLIF(SUM(post_count), 0)", ",.2f")
]


def main():
    app = create_app()
    with app.app_context():
        from superset.connectors.sqla.models import SqlaTable, SqlMetric
        from superset.models.core import Database
        from superset.models.dashboard import Dashboard
        from superset.models.slice import Slice

        existing = db.session.query(Dashboard).filter_by(slug=SLUG).one_or_none()
        if existing:
            print(f"Дашборд уже существует: /superset/dashboard/{SLUG}/")
            return

        admin = security_manager.find_user(username=os.environ["SUPERSET_ADMIN_USERNAME"])
        if not admin:
            raise RuntimeError("Сначала выполните docker compose run --rm superset-init")

        user = quote_plus(os.environ["POSTGRES_USER"])
        password = quote_plus(os.environ["POSTGRES_PASSWORD"])
        dbname = quote_plus(os.environ["POSTGRES_DB"])
        database = Database(database_name="Крутая БД", expose_in_sqllab=True)
        database.sqlalchemy_uri = f"postgresql+psycopg2://{user}:{password}@postgres:5432/{dbname}"
        db.session.add(database)
        db.session.flush()

        dataset = SqlaTable(database=database, schema="dm", table_name="posts_by_user", owners=[admin])
        db.session.add(dataset)
        db.session.flush()
        dataset.fetch_metadata()
        for name, label, expression, fmt in METRICS:
            db.session.add(SqlMetric(table=dataset, metric_name=name, verbose_name=label, expression=expression, d3format=fmt))

        common = {"datasource": f"{dataset.id}__table", "time_range": "No filter",
                  "adhoc_filters": [], "row_limit": 1000}
        specs = [
            ("Всего постов, шт.", "big_number_total", {"metric": "posts", "y_axis_format": ",.0f"}),
            ("Средняя длина поста по авторам", "echarts_timeseries_bar", {
                "metrics": ["avg_body_chars"], "x_axis": "user_id", "groupby": [],
                "x_axis_title": "ID автора", "y_axis_title": "Символов на пост", "y_axis_format": ",.2f"}),
            ("Посты и символы по авторам", "table", {
                "query_mode": "raw", "all_columns": ["user_id", "post_count", "body_chars"],
                "page_length": 15, "include_search": False})
        ]
        charts = []
        for name, kind, options in specs:
            chart = Slice(slice_name=name, datasource_id=dataset.id,
                          datasource_type="table", owners=[admin], viz_type=kind)
            chart.params = json.dumps({**common, "viz_type": kind, **options}, ensure_ascii=False)
            db.session.add(chart)
            charts.append(chart)
        db.session.flush()

        positions = {
            "DASHBOARD_VERSION_KEY": "v2",
            "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
            "GRID_ID": {"id": "GRID_ID", "type": "GRID", "children": ["ROW-1", "ROW-2"], "parents": ["ROOT_ID"]},
            "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": TITLE}}
        }
        for row_id, row_charts, widths, height in [
            ("ROW-1", charts[:2], [4, 8], 40), ("ROW-2", charts[2:], [12], 45),
        ]:
            chart_ids = [f"CHART-{chart.id}" for chart in row_charts]
            positions[row_id] = {"id": row_id, "type": "ROW", "children": chart_ids,
                                 "parents": ["ROOT_ID", "GRID_ID"],
                                 "meta": {"background": "BACKGROUND_TRANSPARENT"}}
            for chart, chart_id, width in zip(row_charts, chart_ids, widths):
                positions[chart_id] = {"id": chart_id, "type": "CHART", "children": [],
                                       "parents": ["ROOT_ID", "GRID_ID", row_id], "meta": {
                                           "chartId": chart.id, "sliceName": chart.slice_name,
                                           "uuid": str(chart.uuid), "width": width, "height": height}}

        author_filter = {
            "id": "NATIVE_FILTER-author", "name": "ID автора", "filterType": "filter_select",
            "targets": [{"datasetId": dataset.id, "column": {"name": "user_id"}}],
            "scope": {"rootPath": ["ROOT_ID"], "excluded": []}, "cascadeParentIds": [],
            "controlValues": {"multiSelect": False, "enableEmptyFilter": False,
                              "defaultToFirstItem": False, "searchAllOptions": False},
            "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
            "type": "NATIVE_FILTER",
        }
        dashboard = Dashboard(dashboard_title=TITLE, slug=SLUG, published=True,
                              owners=[admin], slices=charts,
                              position_json=json.dumps(positions, ensure_ascii=False),
                              json_metadata=json.dumps({"native_filter_configuration": [author_filter]},
                                                       ensure_ascii=False))
        db.session.add(dashboard)
        db.session.commit()
        print(f"Готово: /superset/dashboard/{SLUG}/")


if __name__ == "__main__":
    main()
