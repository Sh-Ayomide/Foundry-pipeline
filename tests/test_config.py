from ingestion.config import Settings


def test_selected_sources_parses_csv():
    settings = Settings(pipeline_sources="csv, api, postgres")
    assert settings.selected_sources == ["csv", "api", "postgres"]


def test_selected_sources_ignores_empty():
    settings = Settings(pipeline_sources="csv,,api,")
    assert settings.selected_sources == ["csv", "api"]
