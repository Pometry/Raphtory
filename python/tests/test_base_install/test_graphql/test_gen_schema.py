from raphtory.graphql import schema


def test_schema_has_the_root_types():
    sdl = schema()
    assert "type QueryRoot" in sdl
    assert "type MutRoot" in sdl
