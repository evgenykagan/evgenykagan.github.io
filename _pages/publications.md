---
layout: archive
title: "Publications"
permalink: /publications/
author_profile: true
description: "Published and accepted papers by Evgeny Kagan (Johns Hopkins Carey Business School) in Management Science, Operations Research, Manufacturing & Service Operations Management, and Production and Operations Management."
---

You can also find my articles on <u><a href="https://scholar.google.com/citations?user=OQ698KEAAAAJ&hl=en">my Google Scholar profile</a>.</u>

{% include base_path %}

{% for post in site.publications reversed %}
  {% include archive-single.html %}
{% endfor %}

