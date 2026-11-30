from __future__ import annotations

import base64
import json
import shutil
import subprocess
from pathlib import Path

import pytest
from PIL import ExifTags, Image
from PIL.TiffImagePlugin import IFDRational

from trr_backend.socials.instagram.asset_manifest_tracks import parse_asset_manifest_tracks
from trr_backend.socials.instagram.asset_metadata import probe_asset_metadata


def test_probe_preserves_exif_gps_iptc_xmp_and_fbmd_from_original_jpeg(tmp_path: Path) -> None:
    source = tmp_path / "asset"
    exif = Image.Exif()
    exif[ExifTags.Base.Make] = "Fixture camera"
    exif[ExifTags.IFD.GPSInfo] = {
        1: "N",
        2: (IFDRational(12, 1), IFDRational(37, 2), IFDRational(0, 1)),
    }
    fbmd = b"FBMD01000a"
    iptc = b"\x1c\x02\x28" + len(fbmd).to_bytes(2, "big") + fbmd
    app13 = b"Photoshop 3.0\x00" + b"8BIM\x04\x04\x00\x00" + len(iptc).to_bytes(4, "big") + iptc + b"\x00"
    extra = b"\xff\xed" + (len(app13) + 2).to_bytes(2, "big") + app13
    xmp = b'<x:xmpmeta xmlns:x="adobe:ns:meta/">fixture</x:xmpmeta>'
    with Image.new("RGB", (3, 2)) as image:
        image.save(source, format="JPEG", exif=exif, xmp=xmp, extra=extra)
    original = source.read_bytes()

    metadata = probe_asset_metadata(source)

    assert metadata["format"]["format_name"] == "JPEG"
    assert metadata["format"]["size"] == len(original)
    assert metadata["format"]["width"] == 3
    assert metadata["format"]["height"] == 2
    assert metadata["format"]["tags"]["jfif_density"] == [1, 1]
    assert metadata["exif"]["Make"] == "Fixture camera"
    assert metadata["exif"]["GPSInfo"]["GPSLatitudeRef"] == "N"
    assert metadata["exif"]["GPSInfo"]["GPSLatitude"][1] == {"numerator": 37, "denominator": 2}
    assert metadata["iptc"]["2:40"]["text"] == fbmd.decode()
    assert base64.b64decode(metadata["fbmd"]["base64"]) == fbmd
    assert base64.b64decode(metadata["xmp"]["base64"]) == xmp
    assert source.read_bytes() == original
    json.dumps(metadata, allow_nan=False)


@pytest.mark.skipif(not (shutil.which("ffmpeg") and shutil.which("ffprobe")), reason="ffmpeg/ffprobe are optional")
def test_probe_video_reads_container_and_codec_from_unnamed_original(tmp_path: Path) -> None:
    source = tmp_path / "asset"
    subprocess.run(
        [
            "ffmpeg",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "color=size=16x12:rate=1",
            "-t",
            "1",
            "-c:v",
            "mpeg4",
            "-metadata",
            "comment=Fixture",
            "-movflags",
            "use_metadata_tags",
            "-f",
            "mp4",
            str(source),
        ],
        check=True,
        timeout=10,
    )
    original = source.read_bytes()

    metadata = probe_asset_metadata(source)

    assert metadata["format"]["tags"]["comment"] == "Fixture"
    assert metadata["streams"][0]["codec_name"] == "mpeg4"
    assert metadata["streams"][0]["height"] == 12
    assert source.read_bytes() == original


def test_probe_ignores_unrecognized_or_nonregular_input(tmp_path: Path) -> None:
    source = tmp_path / "asset"
    source.write_bytes(b"unrecognized")
    link = tmp_path / "link"
    link.symlink_to(source)
    assert probe_asset_metadata(source) == {}
    assert probe_asset_metadata(link) == {}
    assert probe_asset_metadata(tmp_path) == {}
    assert probe_asset_metadata("https://cdninstagram.com/example.mp4") == {}


def test_manifest_dash_inherits_roles_and_keeps_direct_alternatives() -> None:
    body = """<?xml version="1.0"?>
    <MPD xmlns="urn:mpeg:dash:schema:mpd:2011">
      <BaseURL>https://video.cdninstagram.com/assets/</BaseURL>
      <Period>
        <AdaptationSet mimeType="video/mp4">
          <Representation id="video1"><BaseURL>full.mp4?one=a&amp;two=b</BaseURL></Representation>
          <Representation id="video2"><BaseURL>small.mp4</BaseURL></Representation>
        </AdaptationSet>
        <AdaptationSet mimeType="audio/mp4">
          <Representation id="audio1"><BaseURL>audio.mp4</BaseURL></Representation>
        </AdaptationSet>
        <AdaptationSet mimeType="application/mp4" lang="en">
          <Representation id="captions" codecs="wvtt"><BaseURL>captions.mp4</BaseURL></Representation>
        </AdaptationSet>
        <AdaptationSet mimeType="video/mp4">
          <Representation id="segmented">
            <BaseURL>segmented.mp4</BaseURL>
            <SegmentTemplate media="$Number$.m4s"/>
          </Representation>
        </AdaptationSet>
      </Period>
    </MPD>"""

    assert parse_asset_manifest_tracks(body.encode("utf-8")) == [
        {
            "role": "video",
            "url": "https://video.cdninstagram.com/assets/full.mp4?one=a&two=b",
            "mime_type": "video/mp4",
            "variant_id": "video1",
        },
        {
            "role": "video",
            "url": "https://video.cdninstagram.com/assets/small.mp4",
            "mime_type": "video/mp4",
            "variant_id": "video2",
        },
        {
            "role": "audio",
            "url": "https://video.cdninstagram.com/assets/audio.mp4",
            "mime_type": "audio/mp4",
            "variant_id": "audio1",
        },
        {
            "role": "subtitle",
            "url": "https://video.cdninstagram.com/assets/captions.mp4",
            "mime_type": "application/mp4",
            "variant_id": "captions",
            "language": "en",
        },
    ]


def test_manifest_handles_bounded_json_and_html_and_applies_platform_url_policy() -> None:
    base_url = "https://images.cdninstagram.com/post/media.mpd"
    document = {
        "cover_url": "cover.jpg",
        "image_versions2": {"candidates": [{"url": "a.jpg"}, {"url": "b.jpg"}]},
        "tracks": [
            {"role": "subtitle", "src": "//media.fbcdn.net/asset.vtt", "language": "en"},
            {"role": "video", "url": "https://cdninstagram.com.example.org/asset.mp4"},
            {"role": "audio", "src": "https://name@cdninstagram.com/audio.m4a"},
        ],
    }
    assert {row["url"] for row in parse_asset_manifest_tracks(json.dumps(document), base_url=base_url)} == {
        "https://images.cdninstagram.com/post/cover.jpg",
        "https://images.cdninstagram.com/post/a.jpg",
        "https://images.cdninstagram.com/post/b.jpg",
        "https://media.fbcdn.net/asset.vtt",
    }
    html = '<video poster="cover.jpg"><source src="video.mp4"><track src="caption.vtt" srclang="en"></video>'
    assert [row["role"] for row in parse_asset_manifest_tracks(html, base_url=base_url)] == [
        "cover",
        "video",
        "subtitle",
    ]
    assert len(parse_asset_manifest_tracks({"images": [f"{i}.jpg" for i in range(100)]}, base_url=base_url)) == 64


def test_manifest_drops_documents_that_exceed_size_or_disallow_doctype() -> None:
    assert parse_asset_manifest_tracks(b" " * (256 * 1024 + 1)) == []
    assert parse_asset_manifest_tracks("<!DOCTYPE MPD><MPD/>") == []
