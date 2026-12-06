from fastapi import Request
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates


templates = Jinja2Templates(directory="src/resources/web_resources/templates")

async def root_page(request: Request):
    return templates.TemplateResponse(request=request, name="init.html", context={"message": "foo_message"})
