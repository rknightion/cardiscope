/* SPDX-License-Identifier: Apache-2.0 */
/* Cardiscope charting module placeholder for M12-C uPlot integration. */
(function () {
  "use strict";

  var api = Object.freeze({
    version: 1
  });

  if (typeof window !== "undefined") {
    window.CardiscopeCharts = api;
  }
})();
