// Ask before submitting a form that carries data-forward-confirm. One delegated
// listener, so it also covers forms HTMX swaps in; capture phase, so it runs
// before anything else that handles the submit.
(function () {
  if (window.forwardNetboxConfirm) { return; }
  window.forwardNetboxConfirm = true;
  document.addEventListener('submit', function (event) {
    var message = event.target.getAttribute('data-forward-confirm');
    if (message && !window.confirm(message)) {
      event.preventDefault();
      event.stopImmediatePropagation();
    }
  }, true);
})();
