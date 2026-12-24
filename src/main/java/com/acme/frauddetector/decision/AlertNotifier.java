package com.acme.frauddetector.decision;

import com.acme.frauddetector.domain.Decision;

public interface AlertNotifier {

    void alert(Decision decision);
}
