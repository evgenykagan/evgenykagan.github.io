---
layout: archive
title: "Current Research"
permalink: /portfolio/
author_profile: true
description: "Working papers by Evgeny Kagan (Johns Hopkins Carey Business School) on AI-based search, emergency department operations, queue design, and startup mentoring."
---


{% include base_path %}

{% for post in site.portfolio reversed %}
  {% include archive-single.html %}
{% endfor %}

