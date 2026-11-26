from tempfile import TemporaryDirectory

from shards import Shards


def run():
    with TemporaryDirectory() as tmp:
        store = Shards(tmp)
        store.seal(iter([(1, "cold"), (2, "cold")]))
        store.seal(iter([(9, "left"), (12, "match"), (14, "right")]))
        store.seal(iter([(30, "other")]))
        result = store.read(12, 14)
        assert result.rows == ((12, "match"),)
        assert result.opened == ("part-0001.sqlite",)
        return result


if __name__ == "__main__":
    result = run()
    print("rows:", result.rows)
    print("opened:", result.opened)
