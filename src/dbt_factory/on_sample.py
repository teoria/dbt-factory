"""Run dbt with its sources pointing at the sample: python -m dbt_factory.on_sample '{"raw_shop": "sample schema"}' build ...

dbt accepts a project it has already read. So the project is read as it is, the schema of each source is changed in memory,
and nothing in the project has to know about the sample.
"""
import json
import sys

from dbt.cli.main import dbtRunner


def main():
    schemas, command, *options = json.loads(sys.argv[1]), *sys.argv[2:]
    if command == "parse":
        sys.exit(0 if dbtRunner().invoke(["--no-use-colors", "parse", *options]).success else 1)
    # `parse` does not know the options that choose what to build.
    read = dbtRunner().invoke(["--no-use-colors", "--quiet", "parse", *options[:options.index("--log-path") + 2]])
    if not read.success:
        sys.exit(1)
    for source in read.result.sources.values():
        if new := schemas.get(source.schema.lower()):
            source.schema = new
            source.relation_name = f'"{source.database}"."{new}"."{source.identifier}"'
    sys.exit(0 if dbtRunner(manifest=read.result).invoke(["--no-use-colors", command, *options]).success else 1)


if __name__ == "__main__":
    main()
