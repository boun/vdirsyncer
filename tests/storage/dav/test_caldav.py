from __future__ import annotations

import contextlib
import datetime
from textwrap import dedent

import aiohttp
import aiostream
import pytest
from aioresponses import aioresponses

from tests import EVENT_TEMPLATE
from tests import TASK_TEMPLATE
from tests import VCARD_TEMPLATE
from tests.storage import format_item
from vdirsyncer import exceptions
from vdirsyncer.cli.discover import DiscoverResult
from vdirsyncer.cli.discover import _compress_collections_cache
from vdirsyncer.cli.discover import _expand_collections_cache
from vdirsyncer.cli.utils import storage_instance_from_config
from vdirsyncer.storage.dav import CalDAVStorage

from . import DAVStorageTests
from . import dav_server


class TestCalDAVStorage(DAVStorageTests):
    storage_class = CalDAVStorage

    @pytest.fixture(params=["VTODO", "VEVENT"])
    def item_type(self, request):
        return request.param

    @pytest.mark.asyncio
    async def test_doesnt_accept_vcard(self, item_type, get_storage_args):
        s = self.storage_class(item_types=(item_type,), **await get_storage_args())

        # Most storages hard-fail, but xandikos doesn't.
        with contextlib.suppress(exceptions.Error, aiohttp.ClientResponseError):
            await s.upload(format_item(VCARD_TEMPLATE))

        assert not await aiostream.stream.list(s.list())

    # The `arg` param is not named `item_types` because that would hit
    # https://bitbucket.org/pytest-dev/pytest/issue/745/
    @pytest.mark.parametrize(
        ("arg", "calls_num"),
        [
            (("VTODO",), 1),
            (("VEVENT",), 1),
            (("VTODO", "VEVENT"), 2),
            (("VTODO", "VEVENT", "VJOURNAL"), 3),
            ((), 1),
        ],
    )
    @pytest.mark.xfail(dav_server == "baikal", reason="Baikal returns 500.")
    @pytest.mark.asyncio
    async def test_item_types_performance(
        self, get_storage_args, arg, calls_num, monkeypatch
    ):
        s = self.storage_class(item_types=arg, **await get_storage_args())
        old_parse = s._parse_prop_responses
        calls = []

        def new_parse(*a, **kw):
            calls.append(None)
            return old_parse(*a, **kw)

        monkeypatch.setattr(s, "_parse_prop_responses", new_parse)
        await aiostream.stream.list(s.list())
        assert len(calls) == calls_num

    @pytest.mark.xfail(
        dav_server == "radicale", reason="Radicale doesn't support timeranges."
    )
    @pytest.mark.asyncio
    async def test_timerange_correctness(self, get_storage_args):
        start_date = datetime.datetime(2013, 9, 10, tzinfo=datetime.timezone.utc)
        end_date = datetime.datetime(2013, 9, 13, tzinfo=datetime.timezone.utc)
        s = self.storage_class(
            start_date=start_date, end_date=end_date, **await get_storage_args()
        )

        too_old_item = format_item(
            dedent(
                """
            BEGIN:VCALENDAR
            VERSION:2.0
            PRODID:-//hacksw/handcal//NONSGML v1.0//EN
            BEGIN:VEVENT
            DTSTART:19970714T170000Z
            DTEND:19970715T035959Z
            SUMMARY:Bastille Day Party
            X-SOMETHING:{r}
            UID:{r}
            END:VEVENT
            END:VCALENDAR
            """
            ).strip()
        )

        too_new_item = format_item(
            dedent(
                """
            BEGIN:VCALENDAR
            VERSION:2.0
            PRODID:-//hacksw/handcal//NONSGML v1.0//EN
            BEGIN:VEVENT
            DTSTART:20150714T170000Z
            DTEND:20150715T035959Z
            SUMMARY:Another Bastille Day Party
            X-SOMETHING:{r}
            UID:{r}
            END:VEVENT
            END:VCALENDAR
            """
            ).strip()
        )

        good_item = format_item(
            dedent(
                """
            BEGIN:VCALENDAR
            VERSION:2.0
            PRODID:-//hacksw/handcal//NONSGML v1.0//EN
            BEGIN:VEVENT
            DTSTART:20130911T170000Z
            DTEND:20130912T035959Z
            SUMMARY:What's with all these Bastille Day Partys
            X-SOMETHING:{r}
            UID:{r}
            END:VEVENT
            END:VCALENDAR
            """
            ).strip()
        )

        await s.upload(too_old_item)
        await s.upload(too_new_item)
        expected_href, _ = await s.upload(good_item)

        ((actual_href, _),) = await aiostream.stream.list(s.list())
        assert actual_href == expected_href

    @pytest.mark.asyncio
    async def test_invalid_resource(self, monkeypatch, get_storage_args):
        args = await get_storage_args(collection=None)

        with aioresponses() as m:
            m.add(args["url"], method="PROPFIND", status=200, body="Hello world")

            with pytest.raises(ValueError):
                s = self.storage_class(**args)
                await aiostream.stream.list(s.list())

        assert len(m.requests) == 1

    @pytest.mark.skipif(dav_server == "icloud", reason="iCloud only accepts VEVENT")
    @pytest.mark.skipif(
        dav_server == "fastmail", reason="Fastmail has non-standard hadling of VTODOs."
    )
    @pytest.mark.xfail(dav_server == "baikal", reason="Baikal returns 500.")
    @pytest.mark.asyncio
    async def test_item_types_general(self, s):
        event = (await s.upload(format_item(EVENT_TEMPLATE)))[0]
        task = (await s.upload(format_item(TASK_TEMPLATE)))[0]
        s.item_types = ("VTODO", "VEVENT")

        async def hrefs():
            return {href async for href, etag in s.list()}

        assert await hrefs() == {event, task}
        s.item_types = ("VTODO",)
        assert await hrefs() == {task}
        s.item_types = ("VEVENT",)
        assert await hrefs() == {event}
        s.item_types = ()
        assert await hrefs() == {event, task}


@pytest.mark.parametrize(
    ("source_url", "authenticated"),
    [
        ("/feeds/remote.ics", True),
        ("https://example.test:443/feeds/remote.ics", True),
        ("https://external.test/remote.ics", False),
        ("https://example.test:8443/remote.ics", False),
        ("http://example.test/remote.ics", False),
    ],
)
@pytest.mark.asyncio
async def test_discover_includes_subscriptions(
    aio_connector, source_url, authenticated
):
    base_url = "https://example.test/caldav/"
    config = {
        "type": "caldav",
        "url": base_url,
        "username": "user",
        "password": "secret",
        "verify_fingerprint": "ab" * 32,
        "instance_name": "remote",
        "item_types": ["VTODO"],
        "start_date": "datetime(2020, 1, 1)",
        "end_date": "datetime(2021, 1, 1)",
    }
    discoverer = DiscoverResult(dict(config), connector=aio_connector)

    body = (
        dedent(
            """\
        <?xml version="1.0" encoding="utf-8"?>
        <d:multistatus xmlns:d="DAV:"
            xmlns:cs="http://calendarserver.org/ns/"
            xmlns:c="urn:ietf:params:xml:ns:caldav">
            <d:response>
                <d:href>/calendars/user/regular/</d:href>
                <d:propstat>
                    <d:status>HTTP/1.1 200 OK</d:status>
                    <d:prop>
                        <d:resourcetype>
                            <d:collection/>
                            <c:calendar/>
                        </d:resourcetype>
                    </d:prop>
                </d:propstat>
            </d:response>
            <d:response>
                <d:href>/calendars/user/subscription/</d:href>
                <d:propstat>
                    <d:status>HTTP/1.1 200 OK</d:status>
                    <d:prop>
                        <d:resourcetype>
                            <d:collection/>
                            <cs:subscribed/>
                        </d:resourcetype>
                        <cs:source>
                            <d:href>{source_url}</d:href>
                        </cs:source>
                    </d:prop>
                </d:propstat>
            </d:response>
        </d:multistatus>
        """
        )
        .format(source_url=source_url)
        .encode("utf-8")
    )

    with aioresponses() as mocks:
        mocks.add(
            base_url,
            method="PROPFIND",
            status=207,
            body=body,
        )
        results = await discoverer.get_self()

    assert len(results) == 2

    subscription = results["subscription"]
    assert subscription["type"] == "subscribed_calendar"
    expected_url = (
        "https://example.test/feeds/remote.ics"
        if source_url.startswith("/")
        else source_url
    )
    assert subscription["url"] == expected_url
    assert subscription["collection"] == "subscription"

    regular = results["regular"]
    assert regular["type"] == "caldav"
    assert regular["url"].endswith("/regular/")
    assert regular["item_types"] == ["VTODO"]

    # Exercise the same merge used when loading a saved discovery result.
    cached = list(
        _compress_collections_cache(
            [("subscription", (subscription, regular))], config, config
        )
    )
    [(_, (subscription, _))] = _expand_collections_cache(cached, config, config)
    storage = await storage_instance_from_config(subscription, connector=aio_connector)
    assert storage.url == expected_url
    assert storage.collection == "subscription"
    assert storage.read_only
    assert storage.instance_name == "remote/subscription"
    assert subscription["verify_fingerprint"] == ("ab" * 32 if authenticated else None)
    assert bool(storage._settings.get("auth")) == authenticated

    item = format_item(EVENT_TEMPLATE)
    with aioresponses() as mocks:
        mocks.get(expected_url, body=item.raw)
        [(href, _)] = await aiostream.stream.list(storage.list())
        fetched, _ = await storage.get(href)
        assert fetched.uid == item.uid
        [request] = next(iter(mocks.requests.values()))
        authorization = request.kwargs["headers"].get("Authorization")
        assert bool(authorization) == authenticated

    with pytest.raises(exceptions.ReadOnlyError):
        await storage.upload(item)
