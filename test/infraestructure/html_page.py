"""Minimal HTML DOM for the web page tests (standard library only): find elements by tag / class, read their text."""
from dataclasses import dataclass, field
from html.parser import HTMLParser
from typing import Dict, List, Optional

_VOID = {"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "source", "track", "wbr"}


@dataclass
class Element:
    tag: str
    attrs: Dict[str, str]
    children: List["Element | str"] = field(default_factory=list)
    parent: Optional["Element"] = None

    @property
    def classes(self) -> List[str]:
        return self.attrs.get("class", "").split()

    @property
    def text(self) -> str:
        """The text content, with the whitespace collapsed."""
        parts: List[str] = []
        for child in self.children:
            parts.append(child if isinstance(child, str) else child.text)
        return " ".join(" ".join(parts).split())

    def elements(self) -> List["Element"]:
        found: List[Element] = []
        for child in self.children:
            if isinstance(child, Element):
                found.append(child)
                found.extend(child.elements())
        return found

    def find_all(self, tag: Optional[str] = None, class_: Optional[str] = None) -> List["Element"]:
        return [e for e in self.elements() if (tag is None or e.tag == tag) and (class_ is None or class_ in e.classes)]

    def find(self, tag: Optional[str] = None, class_: Optional[str] = None) -> "Element":
        found = self.find_all(tag, class_)
        assert len(found) == 1, f"expected one <{tag or '*'} class={class_}>, found {len(found)}"
        return found[0]


class _Builder(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.root = Element("#document", {})
        self.current = self.root

    def handle_starttag(self, tag, attrs):
        element = Element(tag, {name: value or "" for name, value in attrs}, parent=self.current)
        self.current.children.append(element)
        if tag not in _VOID:
            self.current = element

    def handle_endtag(self, tag):
        node = self.current
        while node is not None and node.tag != tag:
            node = node.parent
        if node is not None and node.parent is not None:
            self.current = node.parent

    def handle_data(self, data):
        self.current.children.append(data)


def parse_html(html: str) -> Element:
    builder = _Builder()
    builder.feed(html)
    builder.close()
    return builder.root
