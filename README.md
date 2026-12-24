# offline for Arizona Tools
Модифицированная версия стандартной библиотеки `socket.http` из [LuaSocket](https://github.com/lunarmodules/luasocket), предназначенная для перевода Arizona Tools в оффлайн-режим путём подмены ответов сервера на запросы к файлу `offline.json`.

## Установка
Замените оригинальный `moonloader/lib/socket/http.lua` на `http.lua` из репозитория.

## Ограничения использования
С этой версией вам недоступны онлайн функции (auth, /getao, запросы к ИИ и тд).
