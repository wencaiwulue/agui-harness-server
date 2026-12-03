import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
ENGLISH = ROOT / "README.md"
CHINESE = ROOT / "README.zh-CN.md"


def test_readme_language_links_and_default_english():
    english = ENGLISH.read_text()
    chinese = CHINESE.read_text()
    assert "[English](README.md) | [简体中文](README.zh-CN.md)" in english
    assert "[English](README.md) | [简体中文](README.zh-CN.md)" in chinese
    assert english.startswith("# AG-UI Harness Server\n\n[English]")


def test_bilingual_readmes_preserve_structure_and_commands():
    english = ENGLISH.read_text()
    chinese = CHINESE.read_text()
    for text in (english, chinese):
        assert text.count("```") % 2 == 0
    assert len(re.findall(r"^#{1,6} ", english, re.MULTILINE)) == len(re.findall(r"^#{1,6} ", chinese, re.MULTILINE))
    command_pattern = r"```(?:bash|python|json|sql)\n(.*?)```"
    normalize = lambda blocks: [
        [line for line in block.splitlines() if not line.lstrip().startswith("#")]
        for block in blocks
    ]
    assert normalize(re.findall(command_pattern, english, re.DOTALL)) == normalize(re.findall(command_pattern, chinese, re.DOTALL))


def test_all_relative_markdown_links_resolve():
    for readme in (ENGLISH, CHINESE):
        for target in re.findall(r"\[[^]]+\]\(([^)]+)\)", readme.read_text()):
            if "://" in target or target.startswith(("#", "mailto:")):
                continue
            path = target.split("#", 1)[0]
            if path:
                assert (ROOT / path).exists(), f"Broken link in {readme.name}: {target}"


def test_readmes_document_ghcr_images_architectures_and_backfill():
    for readme in (ENGLISH, CHINESE):
        text = readme.read_text()
        assert "ghcr.io/wencaiwulue/harness-server-control" in text
        assert "ghcr.io/wencaiwulue/harness-server-harness" in text
        assert "ghcr.io/wencaiwulue/harness-server-sandbox" in text
        assert "linux/amd64" in text
        assert "linux/arm64" in text
        assert "gh workflow run docker-publish.yml --repo wencaiwulue/harness-server -f tag=v0.0.1" in text
